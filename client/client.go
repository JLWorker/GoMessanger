package client

import (
	"fmt"
	"github.com/google/uuid"
	"messenger/communication"
	"messenger/communication/responses"
	"messenger/server"
	"sync"
	"sync/atomic"
	"time"
)

const defaultOutputChannelSize = 10

var rwLock = sync.RWMutex{}

type Client struct {
	outputChannel     chan *responses.Response
	server            *server.Server
	outChannelSize    int
	insideConcChannel chan communication.Command
	stopFlag          int32
	personalChannels  map[string]chan *responses.Response
}

func Constructor(outChannelSize *int) {
	if outChannelSize == nil {
		defaultInSize := defaultOutputChannelSize
		outChannelSize = &defaultInSize
	}
	client := Client{
		outputChannel:     make(chan *responses.Response, *outChannelSize),
		server:            nil,
		outChannelSize:    *outChannelSize,
		insideConcChannel: make(chan communication.Command, *outChannelSize),
	}
	curServer := server.Constructor(nil, client.outputChannel)
	client.server = curServer
	client.initSenders()
}

func (c *Client) RegisterNewUser(username, email string) *responses.Response {
	command := &communication.RegistrationUserCommand{
		Abstract: communication.AbstractCommand{CommandId: uuid.NewString()},
		Username: username,
		Email:    email,
	}
	return c.startAggregationSteps(command, command.Abstract.CommandId)
}

func (c *Client) CreateGroup(groupName string) *responses.Response {
	command := &communication.CreateGroupCommand{
		Abstract:  communication.AbstractCommand{CommandId: uuid.NewString()},
		NameGroup: groupName,
	}
	return c.startAggregationSteps(command, command.Abstract.CommandId)
}

func (c *Client) SubscribeOnGroup(groupId string, user *communication.User) *responses.Response {
	command := &communication.SubscribeAndUnsubscribeToGroup{
		Abstract:    communication.AbstractCommand{CommandId: uuid.NewString()},
		GroupId:     groupId,
		User:        user,
		IsSubscribe: true,
	}
	return c.startAggregationSteps(command, command.Abstract.CommandId)
}

func (c *Client) UnsubscribeOnGroup(groupId string, user *communication.User) *responses.Response {
	command := &communication.SubscribeAndUnsubscribeToGroup{
		Abstract:    communication.AbstractCommand{CommandId: uuid.NewString()},
		GroupId:     groupId,
		User:        user,
		IsSubscribe: true,
	}
	return c.startAggregationSteps(command, command.Abstract.CommandId)
}

func (c *Client) SendMessage(groupId, userId, context string) *responses.Response {

	message := &communication.Message{
		Id:         uuid.NewString(),
		GroupId:    groupId,
		UserId:     userId,
		Context:    context,
		CreateDate: time.Now(),
	}

	command := &communication.SendMessage{
		Abstract: communication.AbstractCommand{CommandId: uuid.NewString()},
		Message:  message,
	}
	return c.startAggregationSteps(command, command.Abstract.CommandId)
}

func (c *Client) GetMessagesFromGroup(groupId string) *responses.Response {
	command := &communication.GetMessagesFromGroup{
		Abstract: communication.AbstractCommand{CommandId: uuid.NewString()},
		GroupId:  groupId,
	}
	return c.startAggregationSteps(command, command.Abstract.CommandId)
}

func (c *Client) startAggregationSteps(command communication.Command, commandId string) *responses.Response {
	channel := c.createNewPersonalChannel(commandId)
	defer close(channel)
	defer delete(c.personalChannels, commandId)
	c.insideConcChannel <- command
	result := <-channel
	return result
}

// создать новый канал
func (c *Client) createNewPersonalChannel(commandId string) chan *responses.Response {
	val, ok := c.personalChannels[commandId]
	if ok {
		close(val)
		delete(c.personalChannels, commandId)
	}
	channel := make(chan *responses.Response)
	c.personalChannels[commandId] = channel
	return channel
}

/* Метод асинхронной отправки команд на сервер */
func (c *Client) initSenders() {
	for i := 0; i < 10; i++ {
		go func() {
			for atomic.LoadInt32(&c.stopFlag) != 1 {
				select {
				case command := <-c.insideConcChannel:
					c.server.InputChannel <- command
				case <-time.After(2 * time.Second):
					fmt.Printf("Timeout")
				}
			}
		}()
	}
}

/* Метод асинхронного чтения из сервера */
func (c *Client) initListeners() {
	for i := 0; i < 10; i++ {
		go func() {
			for atomic.LoadInt32(&c.stopFlag) != 1 {
				select {
				case response := <-c.outputChannel:
					{
						userId := response.Id
						if userId == "undefined" {
							fmt.Printf("Found undefined response")
						}
						c.writeInUserResponses(userId, response)
					}
				case <-time.After(2 * time.Second):
					fmt.Printf("Timeout")
				}
			}
		}()
	}
}

func (c *Client) validateResponse(response *responses.Response) {
	userId := response.UserId
	if userId == "undefined" {
		fmt.Printf("Found undefined response")
	}

}

// sync чтение из мапы
func (c *Client) writeInUserResponses(userId string, response *responses.Response) bool {
	rwLock.Lock()
	defer rwLock.Unlock()
	val, ok := c.personalChannels[userId]
	if !ok {
		fmt.Printf("Undefined channel for userId - %s", userId)
	} else {
		val <- response
	}
	return true
}

func (c *Client) StopAll() {
	c.server.Stop()
}
