package communication

import (
	"errors"
	"github.com/google/uuid"
	"strings"
)

type Group struct {
	Id            string
	Name          string
	Users         map[string]*User
	Messages      []*Message
	ActiveChannel chan *Message
}

func GroupConstructor(user *User, nameGroup string) (*Group, error) {
	if user == nil || len(strings.TrimSpace(nameGroup)) == 0 {
		return nil, errors.New("User is nil or invalid nameGroup")
	}
	return &Group{
		Id:            uuid.NewString(),
		Name:          nameGroup,
		Users:         map[string]*User{user.Id: user},
		Messages:      []*Message{},
		ActiveChannel: make(chan *Message, 10),
	}, nil
}
