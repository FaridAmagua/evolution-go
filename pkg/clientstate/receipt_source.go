package clientstate

import (
	"context"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// ReceiptSource resolves WhatsApp's private peer alias using only the local
// session store. It never connects a session or makes a WhatsApp request.
func ReceiptSource(ctx context.Context, client *whatsmeow.Client, peer types.JID) string {
	var lookup func(context.Context, types.JID) (types.JID, error)
	if client != nil && client.Store != nil && client.Store.LIDs != nil {
		lookup = client.Store.LIDs.GetPNForLID
	}
	return receiptSource(ctx, peer, lookup)
}

func receiptSource(ctx context.Context, peer types.JID, lookup func(context.Context, types.JID) (types.JID, error)) string {
	peer = peer.ToNonAD()
	if peer.Server == types.HiddenUserServer && lookup != nil {
		if phone, err := lookup(ctx, peer); err == nil && !phone.IsEmpty() && phone.Server == types.DefaultUserServer {
			return phone.ToNonAD().User
		}
	}
	if peer.Server == types.DefaultUserServer {
		return peer.User
	}
	// Retain the namespace: an unresolved LID must never look like a phone.
	return peer.String()
}
