package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/examples/graphql/service"
)

const testSecret = "0123456789abcdef0123456789abcdef-test-only"

// withAuth installs a manager for one test, resets the in-memory data and
// returns a token issuer. Nothing here is a real credential.
func withAuth(t *testing.T) func(user string, ttl time.Duration) string {
	t.Helper()
	oldManager, oldDev := authManager, development
	manager, err := newAuthManager(testSecret)
	if err != nil {
		t.Fatal(err)
	}
	authManager = manager
	service.Reset()
	t.Cleanup(func() { authManager, development = oldManager, oldDev; service.Reset() })
	return func(user string, ttl time.Duration) string {
		token, err := manager.GenerateToken(auth.UserInfo{ID: user}, ttl)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
}

type gqlResult struct {
	Data   json.RawMessage
	Errors []struct {
		Message    string
		Extensions struct{ Code string }
	}
}

// stackSender builds one stack and returns a function that posts to /query.
func stackSender(t *testing.T, stack string) func(token, query string) (int, gqlResult) {
	t.Helper()
	do := func(r *http.Request) (int, []byte) {
		switch stack {
		case "fiber":
			res, err := newFiberApp().Test(r)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, _ := io.ReadAll(res.Body)
			return res.StatusCode, body
		}
		var h http.Handler
		switch stack {
		case "nethttp":
			h = newNetHTTPHandler()
		case "gin":
			h = newGinRouter()
		case "echo":
			h = newEchoRouter()
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code, w.Body.Bytes()
	}
	return func(token, query string) (int, gqlResult) {
		payload, _ := json.Marshal(map[string]string{"query": query})
		r := httptest.NewRequest("POST", "/query", strings.NewReader(string(payload)))
		r.Header.Set("Content-Type", "application/json")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		status, body := do(r)
		var res gqlResult
		_ = json.Unmarshal(body, &res) // non-GraphQL bodies (401) leave res empty
		return status, res
	}
}

func code(res gqlResult) string {
	if len(res.Errors) == 0 {
		return ""
	}
	return res.Errors[0].Extensions.Code
}

func TestAuthAndMutationsOnAllStacks(t *testing.T) {
	for _, stack := range []string{"nethttp", "fiber", "gin", "echo"} {
		t.Run(stack, func(t *testing.T) {
			issue := withAuth(t)
			send := stackSender(t, stack)

			// Anonymous callers can read public data.
			if status, res := send("", "{posts(first:1){id}}"); status != 200 || len(res.Errors) != 0 {
				t.Fatalf("anonymous read: %d %+v", status, res)
			}
			// ...but not `me` or mutations: resolvers decide, not the middleware.
			if _, res := send("", "{me{id}}"); code(res) != "UNAUTHENTICATED" {
				t.Fatalf("anonymous me: %+v", res)
			}
			if _, res := send("", `mutation{createPost(title:"x"){id}}`); code(res) != "UNAUTHENTICATED" {
				t.Fatalf("anonymous mutation: %+v", res)
			}
			if len(service.GetPosts()) != 3 {
				t.Fatal("anonymous mutation wrote data")
			}

			// A bad or expired token is rejected, never treated as anonymous.
			expired := issue("1", time.Second)
			time.Sleep(1100 * time.Millisecond)
			for name, token := range map[string]string{"garbage": "not-a-jwt", "expired": expired} {
				if status, _ := send(token, "{posts(first:1){id}}"); status != 401 {
					t.Fatalf("%s token: status %d, want 401", name, status)
				}
			}

			// `me` returns the verified caller.
			_, res := send(issue("2", time.Minute), "{me{id name}}")
			if string(res.Data) != `{"me":{"id":2,"name":"Bob"}}` {
				t.Fatalf("me: %s %+v", res.Data, res.Errors)
			}

			// createPost: author is the caller, the new post is visible in the same
			// request (loader cleared), and bad input is a public 400-class error.
			_, res = send(issue("1", time.Minute), `mutation{createPost(title:"  Hello  "){id title authorId author{name posts(first:100){title}}}}`)
			var created struct {
				CreatePost struct {
					ID       int
					Title    string
					AuthorID int
					Author   struct {
						Name  string
						Posts []struct{ Title string }
					}
				}
			}
			if err := json.Unmarshal(res.Data, &created); err != nil || len(res.Errors) != 0 {
				t.Fatalf("createPost: %s %+v", res.Data, res.Errors)
			}
			c := created.CreatePost
			if c.Title != "Hello" || c.AuthorID != 1 || c.Author.Name != "Alice" || c.ID != 104 || len(c.Author.Posts) != 3 {
				t.Fatalf("createPost result: %+v", c)
			}
			// Two mutations in one request: the first memoizes the author's posts in the
			// loader, so the second only sees its own post if CreatePost cleared it.
			_, res = send(issue("2", time.Minute), `mutation{a:createPost(title:"A"){author{posts(first:100){id}}} b:createPost(title:"B"){author{posts(first:100){id}}}}`)
			var twice struct {
				A, B struct {
					Author struct{ Posts []struct{ ID int } }
				}
			}
			if err := json.Unmarshal(res.Data, &twice); err != nil || len(res.Errors) != 0 {
				t.Fatalf("two mutations: %s %+v", res.Data, res.Errors)
			}
			// Bob had 1 post; a sees 2, b must see 3 (stale loader would show 2).
			if len(twice.A.Author.Posts) != 2 || len(twice.B.Author.Posts) != 3 {
				t.Fatalf("stale loader after mutation: a=%d b=%d", len(twice.A.Author.Posts), len(twice.B.Author.Posts))
			}
			for _, bad := range []string{`mutation{createPost(title:"   "){id}}`, `mutation{createPost(title:"` + strings.Repeat("a", 201) + `"){id}}`} {
				if _, res := send(issue("1", time.Minute), bad); code(res) != "BAD_USER_INPUT" {
					t.Fatalf("bad title: %+v", res)
				}
			}
			// A valid token for a user that does not exist may not write.
			before := len(service.GetPosts())
			if _, res := send(issue("999", time.Minute), `mutation{createPost(title:"ghost"){id}}`); code(res) != "FORBIDDEN" {
				t.Fatalf("unknown user: %+v", res)
			}
			if len(service.GetPosts()) != before {
				t.Fatal("unknown user wrote data")
			}
		})
	}
}

func TestNullableUserAndLoaderErrors(t *testing.T) {
	withAuth(t)
	send := stackSender(t, "nethttp")

	_, res := send("", "{user(id:1){name}}")
	if string(res.Data) != `{"user":{"name":"Alice"}}` || len(res.Errors) != 0 {
		t.Fatalf("existing user: %s %+v", res.Data, res.Errors)
	}
	// ErrNotFound is handled in the resolver: null data and no error.
	_, res = send("", "{user(id:404){name}}")
	if string(res.Data) != `{"user":null}` || len(res.Errors) != 0 {
		t.Fatalf("missing user: %s %+v", res.Data, res.Errors)
	}
	// The same missing key through a non-null field surfaces as a public 404 code,
	// not a masked INTERNAL_ERROR (posts of user 3 exist; make an orphan post).
	service.CreatePost(404, "orphan")
	_, res = send("", "{posts(first:100){author{id}}}")
	if code(res) != "NOT_FOUND" {
		t.Fatalf("orphan author: want NOT_FOUND, got %+v", res.Errors)
	}
}

func TestDevTokenEndpoint(t *testing.T) {
	withAuth(t)
	development = true
	h := newNetHTTPHandler()

	// Token minted by /dev/token authenticates /query.
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/dev/token?user=3", nil))
	var tok struct {
		AccessToken string `json:"access_token"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &tok) != nil || tok.AccessToken == "" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("token: %d %s", w.Code, w.Body)
	}
	r := httptest.NewRequest("POST", "/query", strings.NewReader(`{"query":"{me{name}}"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !strings.Contains(w.Body.String(), `"name":"Charlie"`) {
		t.Fatalf("me with minted token: %s", w.Body)
	}

	for _, tc := range []struct {
		method, url string
		status      int
	}{{"POST", "/dev/token?user=abc", 400}, {"POST", "/dev/token?user=0", 400}, {"POST", "/dev/token", 400}, {"GET", "/dev/token?user=1", 405}} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.url, nil))
		if w.Code != tc.status {
			t.Fatalf("%s %s: %d, want %d", tc.method, tc.url, w.Code, tc.status)
		}
	}

	// Not mounted in production mode, and not without a secret.
	development = false
	w = httptest.NewRecorder()
	newNetHTTPHandler().ServeHTTP(w, httptest.NewRequest("POST", "/dev/token?user=1", nil))
	if w.Code != 404 {
		t.Fatalf("production mode serves /dev/token: %d", w.Code)
	}
	// Without a secret the route is not registered. In dev mode the catch-all "/"
	// Playground route answers instead, so assert that no token is issued.
	development, authManager = true, nil
	w = httptest.NewRecorder()
	newNetHTTPHandler().ServeHTTP(w, httptest.NewRequest("POST", "/dev/token?user=1", nil))
	if strings.Contains(w.Body.String(), "access_token") {
		t.Fatalf("no secret issued a token: %d %s", w.Code, w.Body)
	}
}

func TestNoSecretRejectsTokensButServesAnonymous(t *testing.T) {
	withAuth(t)
	authManager = nil
	send := stackSender(t, "nethttp")
	if status, res := send("", "{users(first:1){id}}"); status != 200 || len(res.Errors) != 0 {
		t.Fatalf("anonymous: %d %+v", status, res)
	}
	if status, _ := send("anything", "{users(first:1){id}}"); status != 401 {
		t.Fatalf("token without configured auth: %d, want 401", status)
	}
	if _, err := newAuthManager("short"); err == nil {
		t.Fatal("short secret accepted")
	}
}
