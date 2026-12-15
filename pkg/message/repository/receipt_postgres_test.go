package message_repository

import (
 "net/url"
 "os"
 "strings"
 "testing"
 "time"
 "sync"
 message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
 "github.com/google/uuid"
 "gorm.io/driver/postgres"
 "gorm.io/gorm"
 "gorm.io/gorm/schema"
)

func TestRecipientReceiptsNeverRegressOrCrossInstances(t *testing.T){
 dsn:=os.Getenv("EVOGO_RECOVERY_TEST_DSN");if dsn==""{t.Skip("isolated PostgreSQL required")}
 u,err:=url.Parse(dsn);if err!=nil||u.Path!="/evogo_recovery_test"||(u.Hostname()!="localhost"&&u.Hostname()!="127.0.0.1"){t.Fatal("isolated database required")}
 namespace:="receipts_"+strings.ReplaceAll(uuid.NewString(),"-","")
 db,err:=gorm.Open(postgres.Open(dsn),&gorm.Config{NamingStrategy:schema.NamingStrategy{TablePrefix:namespace+"."}});if err!=nil{t.Fatal(err)}
 if err:=db.Exec(`CREATE SCHEMA "`+namespace+`"`).Error;err!=nil{t.Fatal(err)}
 defer db.Exec(`DROP SCHEMA "`+namespace+`" CASCADE`)
 if err:=db.AutoMigrate(&message_model.Message{});err!=nil{t.Fatal(err)}
 repo:=NewMessageRepository(db);stamp:=time.Now().UTC()
 var wg sync.WaitGroup
 for _,state:=range []string{"Read","Delivered","Received","Delivered"}{wg.Add(1);go func(state string){defer wg.Done();m:=message_model.Message{MessageID:"synthetic",InstanceID:"owner",Status:state,Source:"15550000000"};if state=="Read"{m.ReadAt=&stamp};if state=="Delivered"{m.DeliveredAt=&stamp};if err:=repo.InsertMessage(m);err!=nil{t.Error(err)}}(state)}
 wg.Wait();m,err:=repo.GetMessageByID("synthetic");if err!=nil||m==nil||m.Status!="Read"||m.ReadAt==nil||m.DeliveredAt==nil{t.Fatal("receipt regression or lost timestamp")}
 if err:=repo.InsertMessage(message_model.Message{MessageID:"synthetic",InstanceID:"other",Status:"Delivered",Source:"15551111111"});err!=nil{t.Fatal(err)}
 m,err=repo.GetMessageByID("synthetic");if err!=nil||m.InstanceID!="owner"||m.Source!="15550000000"||m.Status!="Read"{t.Fatal("cross-instance receipt overwrite")}
}
