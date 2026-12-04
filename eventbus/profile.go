package eventbus

import (
	"fmt"
	"sort"
	"strings"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// ProfileProduction makes Open and Start enforce the production requirements
// listed in eventbus/reference/README.md ("Production profile").
const ProfileProduction = "production"

// profileFinding is one production-profile requirement that is not met. code
// is the key accepted by Config.ProfileExceptions.
type profileFinding struct {
	code    string
	subject string // "config", "task x", "event y"
	msg     string
}

func (f profileFinding) String() string { return fmt.Sprintf("[%s] %s: %s", f.code, f.subject, f.msg) }

// resolveProfile logs warnings and excepted violations, and returns one error
// listing every remaining violation, so an operator fixes them in one pass.
func resolveProfile(logger Logger, exceptions map[string]string, violations, warnings []profileFinding) error {
	for _, w := range warnings {
		// A warning an operator has accepted on purpose is logged once at Info
		// with the reason instead of warning on every Start.
		if reason, ok := exceptions[w.code]; ok {
			logger.InfoAsync("eventbus: production profile warning accepted", "code", w.code, "subject", w.subject, "reason", reason)
			continue
		}
		logger.WarnAsync("eventbus: production profile warning", "code", w.code, "subject", w.subject, "detail", w.msg)
	}
	var failed []string
	for _, v := range violations {
		if reason, ok := exceptions[v.code]; ok {
			logger.WarnAsync("eventbus: production profile exception applied", "code", v.code, "subject", v.subject, "reason", reason)
			continue
		}
		failed = append(failed, v.String())
	}
	if len(failed) == 0 {
		return nil
	}
	return fmt.Errorf("%w: production profile: %d violation(s): %s (accept one deliberately with Config.ProfileExceptions[code] = reason)",
		ErrInvalidConfig, len(failed), strings.Join(failed, "; "))
}

// checkProductionConfig lists every Config-level production requirement.
func (c *Config) checkProductionConfig() error {
	var v []profileFinding
	add := func(code, msg string) { v = append(v, profileFinding{code, "config", msg}) }
	if c.Namespace == DefaultNamespace {
		add("namespace_default", fmt.Sprintf("Namespace must not be the default %q; name it after the application and environment", DefaultNamespace))
	}
	if isNoopLogger(c.Logger) {
		add("logger_noop", "Logger must be a real logger, not the no-op default")
	}
	if _, ok := c.Metrics.(noopMetrics); ok {
		add("metrics_noop", "Metrics must be a real implementation, not the no-op default")
	}
	if c.MaxTopologies <= 0 {
		add("max_topologies", "MaxTopologies must be greater than zero")
	}
	if c.MaxSubscribers <= 0 {
		add("max_subscribers", "MaxSubscribers must be greater than zero")
	}
	if c.MaxInflightBytes <= 0 {
		add("max_inflight_bytes", "MaxInflightBytes must be greater than zero")
	}
	if c.ShutdownTimeout <= 0 {
		add("shutdown_timeout", "ShutdownTimeout must be greater than zero so Stop cannot hang on a stuck handler")
	}
	if c.SettleRetries < 1 {
		add("settle_retries", "SettleRetries must be at least 1 so one transient settle failure does not abort the session")
	}
	return resolveProfile(c.Logger, c.ProfileExceptions, v, nil)
}

func isNoopLogger(l Logger) bool {
	switch l := l.(type) {
	case noopLogger:
		return true
	case safeLogger:
		return isNoopLogger(l.base)
	}
	return false
}

// checkStartProfile runs at Start, before anything is provisioned. Timing
// findings are warnings normally and violations under the production profile;
// the production profile also asks every topology and the driver for theirs.
func (e *engine) checkStartProfile() error {
	timing := e.timingFindings()
	if e.cfg.Profile != ProfileProduction {
		for _, f := range timing {
			e.cfg.Logger.WarnAsync("eventbus: risky timing configuration", "subject", f.subject, "detail", f.msg)
		}
		return nil
	}
	violations := timing
	var warnings []profileFinding
	// The connection is shared by every topology, so check it once.
	if cv, ok := e.transport.(transport.ConnectionValidator); ok {
		findings, err := guardValue(panicScopeProvisioning, "validate connection", nil, func() ([]transport.ProductionFinding, error) {
			return cv.ValidateConnection(), nil
		})
		if err != nil {
			violations = append(violations, profileFinding{"connection_validator", "connection", err.Error()})
		}
		for _, f := range findings {
			pf := profileFinding{f.Code, "connection", f.Message}
			if f.Warning {
				warnings = append(warnings, pf)
			} else {
				violations = append(violations, pf)
			}
		}
	}
	validator, _ := e.transport.(transport.ProductionValidator)
	for _, subject := range sortedKeys(e.taskTopologies, e.eventTopologies) {
		topo, ok := e.taskTopologies[strings.TrimPrefix(subject, "task ")]
		if !ok {
			topo = e.eventTopologies[strings.TrimPrefix(subject, "event ")]
		}
		if version, _ := topo.Options[transport.ResourceNameVersionOption].(string); version == transport.ResourceNameVersionLegacy {
			violations = append(violations, profileFinding{"legacy_resource_names", subject,
				"WithLegacyResourceNames is a migration option; drain the legacy resources and use v2 names"})
		}
		if validator == nil {
			continue
		}
		findings, err := guardValue(panicScopeProvisioning, "validate production", nil, func() ([]transport.ProductionFinding, error) {
			return validator.ValidateProduction(topo), nil
		})
		if err != nil {
			violations = append(violations, profileFinding{"production_validator", subject, err.Error()})
			continue
		}
		for _, f := range findings {
			pf := profileFinding{f.Code, subject, f.Message}
			if f.Warning {
				warnings = append(warnings, pf)
			} else {
				violations = append(violations, pf)
			}
		}
	}
	if cv, ok := e.transport.(transport.ConsumerProductionValidator); ok {
		consumers := e.consumerFindings(cv)
		violations = append(violations, consumers.violations...)
		warnings = append(warnings, consumers.warnings...)
	}
	return resolveProfile(e.cfg.Logger, e.cfg.ProfileExceptions, violations, warnings)
}

type profileFindings struct{ violations, warnings []profileFinding }

// consumerFindings asks the driver about every local consumer: each task with
// a handler and each subscriber, in a stable order. Producer-only topologies
// have no consumer, so rules about reading are not applied to them.
func (e *engine) consumerFindings(cv transport.ConsumerProductionValidator) profileFindings {
	var out profileFindings
	check := func(subject string, topo Topology) {
		plan := e.planFor(topo)
		findings, err := guardValue(panicScopeProvisioning, "validate consumer production", nil, func() ([]transport.ProductionFinding, error) {
			return cv.ValidateConsumerProduction(topo, plan), nil
		})
		if err != nil {
			out.violations = append(out.violations, profileFinding{"consumer_production_validator", subject, err.Error()})
			return
		}
		for _, f := range findings {
			pf := profileFinding{f.Code, subject, f.Message}
			if f.Warning {
				out.warnings = append(out.warnings, pf)
			} else {
				out.violations = append(out.violations, pf)
			}
		}
	}
	var subjects []string
	topologies := map[string]Topology{}
	for jobType := range e.handlers {
		subject := "task " + jobType
		subjects = append(subjects, subject)
		topologies[subject] = e.taskTopologies[jobType]
	}
	for eventName, groups := range e.subscribers {
		for group := range groups {
			subject := "event " + eventName + "/" + group
			subjects = append(subjects, subject)
			topologies[subject] = e.subTopologies[eventName][group]
		}
	}
	sort.Strings(subjects)
	for _, subject := range subjects {
		check(subject, topologies[subject])
	}
	return out
}

// sortedKeys returns "task <name>" and "event <name>" for every declared
// topology in a stable order. A name cannot be both kinds.
func sortedKeys(tasks, events map[string]Topology) []string {
	out := make([]string, 0, len(tasks)+len(events))
	for name := range tasks {
		out = append(out, "task "+name)
	}
	for name := range events {
		out = append(out, "event "+name)
	}
	sort.Strings(out)
	return out
}
