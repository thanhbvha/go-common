// Package chaos holds the EventBus fault-injection and soak harness.
// Everything is in _test.go files behind the integration build tag
// and is skipped unless EVENTBUS_CHAOS=1 (fault drills) or
// EVENTBUS_SOAK_DURATION is set (soak), because the tests start and break
// disposable Docker brokers. See README.md.
package chaos
