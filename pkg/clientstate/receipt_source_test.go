package clientstate

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestReceiptSourceLocalAlias(t *testing.T) {
	lid := types.NewJID("123456", types.HiddenUserServer)
	phone := types.NewJID("34600000000", types.DefaultUserServer)
	for _, tc := range []struct {
		name string
		peer types.JID
		lookup func(context.Context, types.JID) (types.JID, error)
		want string
	}{
		{"phone", phone, nil, phone.User},
		{"local mapping", lid, func(context.Context, types.JID) (types.JID, error) { return phone, nil }, phone.User},
		{"unknown alias", lid, nil, lid.String()},
		{"lookup error", lid, func(context.Context, types.JID) (types.JID, error) { return types.EmptyJID, errors.New("unavailable") }, lid.String()},
		{"wrong namespace", lid, func(context.Context, types.JID) (types.JID, error) { return lid, nil }, lid.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := receiptSource(context.Background(), tc.peer, tc.lookup); got != tc.want { t.Fatalf("got %q, want %q", got, tc.want) }
		})
	}
}
