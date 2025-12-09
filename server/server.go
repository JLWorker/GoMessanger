package server

import (
	"errors"
	"fmt"
	"github.com/google/uuid"
	"messenger/communication"
	"messenger/communication/responses"
	"strings"
	"sync/atomic"
	"time"
)

const defaultSize = 10

type Server struct {
	registerUserChannel chan *communication.User
	users               map[string]*communication.User
	groupChannels       map[string]*communication.Group

	InputChannel  chan communication.Command
	outputChannel chan *responses.Response
	stopFlag      int32
}

func Constructor(userChannelBufferSize *int, outChannel chan *responses.Response) *Server {
	if userChannelBufferSize == nil || *userChannelBufferSize <= 0 {
		defaultSz := defaultSize
		userChannelBufferSize = &defaultSz
	}
	return &Server{
		registerUserChannel: make(chan *communication.User, *userChannelBufferSize),
		users:               map[string]*communication.User{},
		groupChannels:       map[string]*communication.Group{},
		InputChannel:        make(chan communication.Command, 10),
		outputChannel:       outChannel,
		stopFlag:            0,
	}
}

func (s *Server) initServer() {
	for i := 0; i < 10; i++ {
		go func() {
			for atomic.LoadInt32(&s.stopFlag) != 1 {
				select {
				case inputMessage := <-s.InputChannel:
					switch msg := inputMessage.(type) {
					case *communication.CreateGroupCommand:
						groupId, err := s.createNewGroup(msg)
						userId := msg.User.Id
						commandId := msg.Abstract.CommandId
						if s.checkOnError(err, userId, commandId) {
							responseBody := &responses.CreateGroupResponse{GroupId: groupId}
							s.sendResponse(responseBody, userId, commandId)
						}
					case *communication.RegistrationUserCommand:
						user, err := s.registerUser(msg)
						commandId := msg.Abstract.CommandId
						if s.checkOnError(err, "undefined", commandId) {
							responseBody := &responses.RegisterUserResponse{CurUser: user}
							s.sendResponse(responseBody, user.Id, commandId)
						}
					case *communication.SubscribeAndUnsubscribeToGroup:
						var result bool
						var err error
						if msg.IsSubscribe {
							result, err = s.subscribeToGroup(msg)
						} else {
							result, err = s.unsubscribeFromGroup(msg)
						}
						userId := msg.User.Id
						commandId := msg.Abstract.CommandId
						if s.checkOnError(err, userId, commandId) {
							responseBody := &responses.SubscribeResponse{Status: result}
							s.sendResponse(responseBody, userId, commandId)
						}
					case *communication.GetMessagesFromGroup:
						commandId := msg.Abstract.CommandId
						messgs, err := s.getMessagesFromGroup(msg)
						if s.checkOnError(err, "undefined", commandId) {
							responseBody := &responses.GetMessagesByGroupResponse{Messages: messgs}
							s.sendResponse(responseBody, "undefined", commandId)
						}
					default:
						errorBody := &responses.ErrorResponse{Er: errors.New(fmt.Sprintf("Unknowsn command - %v", msg))}
						s.sendResponse(errorBody, "undefined", "undefined")
					}
				case <-time.After(2 * time.Second):
					fmt.Printf("Timeout on read")
				}
			}
		}()
	}
}

func (s *Server) checkOnError(err error, userId, commandId string) bool {
	if err != nil {
		s.sendResponse(nil, userId, commandId)
		return false
	}
	return true
}

func (s *Server) sendResponse(responseBody responses.ResponseBody, userId, commandId string) {
	response := responses.Response{
		commandId,
		userId,
		nil,
	}
	var respBody responses.ResponseBody
	if responseBody == nil {
		respBody = &responses.ErrorResponse{
			Er: errors.New("500, Response body is null"),
		}
	} else {
		respBody = responseBody
	}
	response.Payload = &respBody
	retries := 3
	for retries > 0 {
		select {
		case s.outputChannel <- &response:
			fmt.Printf("Success sending response!")
		case <-time.After(3 * time.Second):
			fmt.Printf("Timeout, retry - %d", retries)
			retries--
		}
	}
}

func (s *Server) Stop() bool {
	b := atomic.CompareAndSwapInt32(&s.stopFlag, 0, 1)
	if !b {
		return true
	}
	close(s.InputChannel)
	close(s.outputChannel)
	for _, v := range s.groupChannels {
		close(v.ActiveChannel)
	}
	return true
}

/*
Регистрация нового пользоватлея в мессенджере
*/
func (s *Server) registerUser(command *communication.RegistrationUserCommand) (*communication.User, error) {
	username := command.Username
	email := command.Email
	if len(strings.TrimSpace(username)) == 0 || len(strings.TrimSpace(email)) == 0 {
		return nil, errors.New("Invalid username or email")
	}
	userId := uuid.NewString()
	user := communication.User{
		userId,
		username,
		email,
		map[string]struct{}{},
	}
	s.users[userId] = &user
	return &user, nil
}

/* Создание новой группы */
func (s *Server) createNewGroup(command *communication.CreateGroupCommand) (groupId string, curError error) {
	user := command.User
	nameGroup := command.NameGroup
	if user == nil {
		curError = errors.New("user or nameGroup is nil")
		return "", curError
	}
	if len(strings.TrimSpace(nameGroup)) == 0 {
		curError = errors.New("Name group can`t be nil")
		return "", curError
	}

	groupId = uuid.NewString()
	group := communication.Group{
		groupId,
		nameGroup,
		map[string]*communication.User{user.Id: user},
		[]*communication.Message{},
		make(chan *communication.Message, 10),
	}
	s.groupChannels[groupId] = &group
	user.Groups[groupId] = struct{}{}
	return groupId, nil
}

/* Подписка на группу */
func (s *Server) subscribeToGroup(command *communication.SubscribeAndUnsubscribeToGroup) (bool, error) {
	groupId := command.GroupId
	user := command.User
	group, er := checkSubscribeAttributes(groupId, user, s)
	if er != nil {
		return false, er
	}
	group.Users[user.Id] = user
	user.Groups[groupId] = struct{}{}
	return true, nil
}

/* Отписка от группы */
func (s *Server) unsubscribeFromGroup(command *communication.SubscribeAndUnsubscribeToGroup) (bool, error) {
	groupId := command.GroupId
	user := command.User
	group, er := checkSubscribeAttributes(groupId, user, s)
	if er != nil {
		return false, er
	}
	delete(group.Users, user.Id)
	delete(user.Groups, groupId)
	user.Groups[groupId] = struct{}{}
	return true, nil
}

/* Получить сообщения из группы */
func (s *Server) getMessagesFromGroup(command *communication.GetMessagesFromGroup) ([]*communication.Message, error) {
	groupId := command.GroupId
	val, ok := s.groupChannels[groupId]
	if !ok {
		return nil, errors.New("Group not found")
	}
	return val.Messages, nil
}

func (s *Server) sendMessageInGroup(message *communication.Message) (error, bool) {
	if message == nil {
		return errors.New("GroupId, userId or context are invalid"), false
	}
	groupId := message.GroupId
	group, er := checkGroupIsAvailable(groupId, s)
	if er != nil {
		return er, false
	}
	retry := 3
	for retry > 0 {
		select {
		case group.ActiveChannel <- message:
			fmt.Println("Success send message!")
			return nil, true
		case <-time.After(10 * time.Second):
			fmt.Printf("Timeout, retry - %d", retry)
			retry--
		}
	}
	return nil, false
}

func checkGroupIsAvailable(groupId string, s *Server) (*communication.Group, error) {
	val, ok := s.groupChannels[groupId]
	if !ok {
		return nil, errors.New("Unknown group")
	}
	return val, nil
}

/* Проверка атрибутов */
func checkSubscribeAttributes(groupId string, user *communication.User, s *Server) (*communication.Group, error) {
	if user == nil {
		return nil, errors.New("GroupId or user can`t be nil")
	}
	if len(strings.TrimSpace(groupId)) == 0 {
		return nil, errors.New("GroupId can`t be nil")
	}
	return checkGroupIsAvailable(groupId, s)
}
