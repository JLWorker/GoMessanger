package communication

import (
	"errors"
	"github.com/google/uuid"
	"strings"
)

type User struct {
	Id       string
	Username string
	Email    string
	Groups   map[string]struct{}
}

func UserConstructor(username, email string) (*User, error) {
	if len(strings.TrimSpace(username)) == 0 || len(strings.TrimSpace(email)) == 0 {
		return nil, errors.New("Invalid username or email")
	}
	return &User{
		Id:       uuid.NewString(),
		Username: username,
		Email:    email,
		Groups:   map[string]struct{}{},
	}, nil
}
