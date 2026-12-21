package integration

import (
	"connectrpc.com/connect"
	pb "github.com/anaregdesign/whistle/pb/whistle/v1"
	pbconnect "github.com/anaregdesign/whistle/pb/whistle/v1/whistlev1connect"
	sdk "github.com/anaregdesign/whistle/sdks/go"
)

// WH-NS-02..04 and WH-MANY-01..03. Leave flint unacknowledged.
// Both Namespaces must keep receiving from a single Camp receiver.
func (f *fixture) checkNamespaces(first *sdk.PullResponse) func() {
	t, ctx, base := f.t, f.t.Context(), address
	if f.embedded {
		base = f.direct.server.URL
	}
	if first.Delivery.Namespace != "flint" || first.Receipt.Namespace != "flint" {
		t.Fatal("missing origin")
	}
	pub, err := sdk.NewClient(applicationClient(t, "publisher"), base, "preview")
	if err != nil {
		t.Fatal(err)
	}
	pull, err := sdk.NewClient(applicationClient(t, "pull"), base, "preview")
	if err != nil {
		t.Fatal(err)
	}
	sender := pbconnect.NewWhistleServiceClient(applicationClient(t, "publisher"), base)
	m := &sdk.Message{Topic: "jobs", Id: "first", Data: []byte("preview")}
	for _, ns := range []string{"", "unregistered", "whistle.flint", "Flint", "flint "} {
		_, err = sender.Publish(ctx, connect.NewRequest(&pb.PublishRequest{Namespace: ns, Message: m}))
		expectCode(t, err, connect.CodeInvalidArgument)
	}
	_, err = pub.LookupPublish(ctx, "jobs", "first")
	expectCode(t, err, connect.CodeNotFound)
	p, err := pub.Publish(ctx, m)
	if err != nil || p.Duplicate || p.PublicationId == first.Receipt.PublicationId {
		t.Fatalf("publication collision: %v %v", p, err)
	}
	second, err := pull.Pull(ctx, "pull", sdk.LaneNormal, 0, "other")
	if err != nil || second.GetDelivery().GetNamespace() != "preview" || second.GetReceipt().GetPublicationId() != p.PublicationId {
		t.Fatalf("starved independent Namespace: %v %v", second, err)
	}
	if f.embedded {
		used := f.direct.pool.Stats().Used
		if used.Receivers != 1 || used.Streams != 0 || used.Workers > 1 {
			t.Fatalf("unexpected live pool reservations with two held Pull heads: %+v", used)
		}
	}
	receiver := pbconnect.NewWhistleServiceClient(applicationClient(t, "pull"), base)
	for ns, r := range map[string]*sdk.Receipt{"flint": second.Receipt, "preview": first.Receipt} {
		_, err = receiver.Ack(ctx, connect.NewRequest(&pb.AckRequest{Namespace: ns, Receipt: r}))
		expectCode(t, err, connect.CodeInvalidArgument)
	}
	for _, c := range []*sdk.Client{f.publisher, pub} {
		progress, err := c.GetProgress(ctx, "pull", sdk.LaneNormal, 0)
		if err != nil || progress.HitchNext != 0 || progress.SettledNext != 0 || progress.EndOffset != 1 {
			t.Fatalf("cross-scope settlement: %v %v", progress, err)
		}
	}
	saved, err := pull.Ack(ctx, second.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		if f.embedded {
			base = f.direct.server.URL
		}
		after, err := sdk.NewClient(applicationClient(t, "pull"), base, "preview")
		if err != nil {
			t.Fatal(err)
		}
		retry, err := after.Ack(ctx, second.Receipt)
		if err != nil || retry.Disposition != saved.Disposition || retry.SettledNext != saved.SettledNext {
			t.Fatalf("lost saved ACK after restart: %v %v", retry, err)
		}
	}
}
