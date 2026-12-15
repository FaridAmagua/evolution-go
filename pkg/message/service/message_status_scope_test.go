package message_service

import (
 "testing"
 instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
 message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
 message_repository "github.com/evolution-foundation/evolution-go/pkg/message/repository"
)

type statusOnlyRepository struct {message_repository.MessageRepository;message *message_model.Message}
func(r statusOnlyRepository)GetMessageByID(_ string)(*message_model.Message,error){return r.message,nil}

func TestStatusReadIsInstanceScopedAndDoesNotNeedAConnectedClient(t *testing.T){
 for _,owner:=range []string{"current","other",""}{
  service:=messageService{messageRepository:statusOnlyRepository{message:&message_model.Message{MessageID:"synthetic",InstanceID:owner,Status:"Read"}}}
  result,_,err:=service.GetMessageStatus(&MessageStatusStruct{Id:"synthetic"},&instance_model.Instance{Id:"current"})
  if err!=nil {t.Fatal(err)}
  if (result!=nil)!=(owner=="current"){t.Fatal("cross-instance receipt exposed")}
 }
}
