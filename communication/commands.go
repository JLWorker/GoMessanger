package communication

type Command interface {
	Notify()
}

type AbstractCommand struct {
	CommandId string
}

type RegistrationUserCommand struct {
	Abstract AbstractCommand
	Username string
	Email    string
}

func (re *RegistrationUserCommand) Notify() {}

type CreateGroupCommand struct {
	Abstract  AbstractCommand
	User      *User
	NameGroup string
}

func (cr *CreateGroupCommand) Notify() {}

type SubscribeAndUnsubscribeToGroup struct {
	Abstract    AbstractCommand
	GroupId     string
	User        *User
	IsSubscribe bool
}

type GetMessagesFromGroup struct {
	Abstract AbstractCommand
	GroupId  string
}

func (gm *GetMessagesFromGroup) Notify() {}

func (su *SubscribeAndUnsubscribeToGroup) Notify() {}

type SendMessage struct {
	Abstract AbstractCommand
	Message  *Message
}

func (se *SendMessage) Notify() {}
