package communication

import (
	"errors"
	"github.com/google/uuid"
	"strings"
	"time"
)

type Message struct {
	Id         string
	GroupId    string
	UserId     string
	Context    string
	CreateDate time.Time
}

func Constructor(groupId, userId, context string) (*Message, error) {
	if len(strings.TrimSpace(groupId)) == 0 ||
		len(strings.TrimSpace(userId)) == 0 ||
		len(strings.TrimSpace(context)) == 0 {
		return nil, errors.New("GroupId or userId or context is nil")
	}
	return &Message{
		Id:         uuid.NewString(),
		GroupId:    groupId,
		UserId:     userId,
		Context:    context,
		CreateDate: time.Now(),
	}, nil
}
