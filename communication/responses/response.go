package responses

import "messenger/communication"

type Response struct {
	Id      string
	UserId  string
	Payload *ResponseBody
}

type ResponseBody interface {
	Notify()
}

type RegisterUserResponse struct {
	CurUser *communication.User
}

func (re *RegisterUserResponse) Notify() {}

type CreateGroupResponse struct {
	GroupId string
}

func (cr *CreateGroupResponse) Notify() {}

type SubscribeResponse struct {
	Status bool
}

func (sb *SubscribeResponse) Notify() {}

type SendMessageResponse struct {
	Status bool
}

func (sn *SendMessageResponse) Notify() {}

type GetMessagesByGroupResponse struct {
	Messages []*communication.Message
}

func (mg *GetMessagesByGroupResponse) Notify() {}

type ErrorResponse struct {
	Er error
}

func (er *ErrorResponse) Notify() {}
