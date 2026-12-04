package service

import (
	"context"
	"sync"

	"github.com/thanhbvha/go-common/v2/examples/graphql/graph/model"
)

var (
	mu    sync.RWMutex
	users = []*model.User{
		{ID: 1, Name: "Alice"},
		{ID: 2, Name: "Bob"},
		{ID: 3, Name: "Charlie"},
	}
	posts = seedPosts()
)

func seedPosts() []*model.Post {
	return []*model.Post{
		{ID: 101, Title: "Alice's First Post", AuthorID: 1},
		{ID: 102, Title: "Alice's Second Post", AuthorID: 1},
		{ID: 103, Title: "Bob's Post", AuthorID: 2},
	}
}

// Reset restores the seed posts. Tests use it to undo mutations.
func Reset() {
	mu.Lock()
	defer mu.Unlock()
	posts = seedPosts()
}

// snapshotPosts returns a copy so callers never race with CreatePost.
func snapshotPosts() []*model.Post {
	mu.RLock()
	defer mu.RUnlock()
	return append([]*model.Post(nil), posts...)
}

func GetUsers() []*model.User {
	return users
}

func GetPosts() []*model.Post {
	return snapshotPosts()
}

func GetPostsByAuthor(authorID int) []*model.Post {
	var res []*model.Post
	for _, p := range snapshotPosts() {
		if p.AuthorID == authorID {
			res = append(res, p)
		}
	}
	return res
}

// CreatePost stores a post for authorID. The caller must already have
// authenticated and authorized authorID; a real service would write to a database.
func CreatePost(authorID int, title string) *model.Post {
	mu.Lock()
	defer mu.Unlock()
	id := 101
	for _, p := range posts {
		id = max(id, p.ID+1)
	}
	post := &model.Post{ID: id, Title: title, AuthorID: authorID}
	posts = append(posts, post)
	return post
}

func FetchUsersBatch(ctx context.Context, ids []int) (map[int]*model.User, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	res := make(map[int]*model.User)
	for _, id := range ids {
		for _, u := range users {
			if u.ID == id {
				res[id] = u
				break
			}
		}
	}
	return res, nil
}

func FetchPostsByAuthorBatch(ctx context.Context, ids []int) (map[int][]*model.Post, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make(map[int][]*model.Post, len(ids))
	for _, id := range ids {
		result[id] = []*model.Post{}
	}
	for _, post := range snapshotPosts() {
		if _, ok := result[post.AuthorID]; ok {
			result[post.AuthorID] = append(result[post.AuthorID], post)
		}
	}
	return result, nil
}
