package config

import (
 "bytes"
 "errors"
 "strings"
 "testing"
 "github.com/DATA-DOG/go-sqlmock"
 "gorm.io/driver/postgres"
 "gorm.io/gorm"
)

func TestDatabaseLogsNeverInterpolateInstanceToken(t *testing.T) {
 raw,mock,err:=sqlmock.New()
 if err!=nil {t.Fatal(err)}
 defer raw.Close()
 var output bytes.Buffer
 db,err:=gorm.Open(postgres.New(postgres.Config{Conn:raw}),&gorm.Config{Logger:databaseLogger(&output)})
 if err!=nil {t.Fatal(err)}
 secret:="SYNTHETIC-PRIVATE-INSTANCE-TOKEN"
 mock.ExpectQuery(`SELECT .*`).WithArgs(secret).WillReturnError(errors.New("synthetic database unavailable"))
 var result struct{ID string}
 db.Raw("SELECT id FROM instances WHERE token = ?",secret).Scan(&result)
 if strings.Contains(output.String(),secret) {t.Fatal("SQL logger leaked parameter")}
 if !strings.Contains(output.String(),"synthetic database unavailable") {t.Fatal("safe error diagnostic missing")}
 if err:=mock.ExpectationsWereMet();err!=nil {t.Fatal(err)}
}
