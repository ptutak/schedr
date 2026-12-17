package schedr

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// wire is testdata/wire.json: what schedr itself signs, opens, folds and computes.
type wire struct {
	Keys struct {
		Own, Peer struct {
			PEM, Public, ID string
		}
	}
	Envelopes []struct {
		Name            string
		Sealed          bool
		Topic           string
		Headers         map[string]string
		Payload, Signed []byte
		Opened          struct {
			Dropped, Kind, Why string
			From               string
			Own                bool
			Unverified         Unverified
			Message            *struct {
				ID, Name, Key string
				Data          json.RawMessage
				At            time.Time
			}
			Item json.RawMessage
		}
	}
	Folds []struct {
		Name    string
		Answers []struct {
			Said   Said
			Reason string
			Copies []CopyAnswer
		}
		Merged []Outcome
	}
	Sizes []struct {
		Data string
		Size int
	}
	Times map[string]time.Time
	IDs   []struct {
		Run, Task string
		MapIndex  int32 `json:"map_index"`
		By        string
		Cleanup   bool
		Text      string
		Before    uint32
		ID        string
	}
}

func readWire(t *testing.T) wire {
	t.Helper()
	text, err := os.ReadFile("testdata/wire.json")
	if err != nil {
		t.Fatal(err)
	}
	var read wire
	if err := json.Unmarshal(text, &read); err != nil {
		t.Fatal(err)
	}
	if len(read.Envelopes) < 30 || len(read.Folds) < 8 || len(read.Sizes) < 8 || len(read.Times) < 5 || len(read.IDs) < 8 {
		t.Fatalf("too few vectors: %d, %d, %d", len(read.Envelopes), len(read.Folds), len(read.IDs))
	}
	return read
}

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func vectorReader(t *testing.T, read wire) *Reader {
	t.Helper()
	own := must(ParseKey([]byte(read.Keys.Own.PEM))).Public()
	peer := must(ParsePublicKey(read.Keys.Peer.Public))
	return must(NewReader(KafkaTopics(DefaultPrefix), "acme", "acme-postman", &own, []Peer{{Name: "other", Keys: []PublicKey{peer}}}))
}

func TestKeysReadAsSchedrReadsThem(t *testing.T) {
	read := readWire(t)
	for _, key := range []struct{ PEM, Public, ID string }{read.Keys.Own, read.Keys.Peer} {
		parsed := must(ParseKey([]byte(key.PEM)))
		if parsed.Public().String() != key.Public || parsed.Public().ID() != key.ID {
			t.Errorf("%s: got %s, %s", key.Public, parsed.Public(), parsed.Public().ID())
		}
		if written := must(parsed.PEM()); string(written) != key.PEM {
			t.Errorf("written as %s", written)
		}
	}
}

func TestEnvelopesOpenAsSchedrOpensThem(t *testing.T) {
	read := readWire(t)
	reader := vectorReader(t, read)
	for _, vector := range read.Envelopes {
		t.Run(vector.Name, func(t *testing.T) {
			envelope := &Envelope{Topic: vector.Topic, Payload: vector.Payload, Headers: vector.Headers}
			if signed := envelope.SignedBytes(); string(signed) != string(vector.Signed) {
				t.Errorf("signed bytes %q, want %q", signed, vector.Signed)
			}
			want := vector.Opened
			if vector.Topic != KafkaTopics(DefaultPrefix).Parcels("acme") {
				if _, err := reader.OpenItem(envelope); !errors.Is(err, ErrMisplaced) {
					t.Errorf("opened as an item: %v", err)
				}
				opened, err := reader.OpenMessage(envelope)
				if want.Message == nil {
					if got, _, _ := drops(err); got != want.Dropped {
						t.Fatalf("got %v, want %q", err, want.Dropped)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				m := want.Message
				if opened.ID != m.ID || opened.Name != m.Name || opened.Key != m.Key ||
					!opened.At.Equal(m.At) || !sameJSON(t, opened.Data, m.Data) {
					t.Errorf("got %+v, want %+v", opened.Message, *m)
				}
				from := ""
				if opened.From != (Address{}) {
					from = opened.From.String()
				}
				if from != want.From || opened.Own != want.Own || opened.Unverified != want.Unverified {
					t.Errorf("got %+v, want %+v", opened, want)
				}
				return
			}
			if _, err := reader.OpenMessage(envelope); !errors.Is(err, ErrMisplaced) {
				t.Errorf("opened as a message: %v", err)
			}
			opened, err := reader.OpenItem(envelope)
			if len(want.Item) == 0 {
				got, kind, why := drops(err)
				if got != want.Dropped || kind != want.Kind || why != want.Why {
					t.Fatalf("got %v, want %+v", err, want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if opened.From.String() != want.From || opened.Postman != vector.Headers[HeaderPostman] {
				t.Errorf("from %s (%s), want %s", opened.From, opened.Postman, want.From)
			}
			// schedr's own reading drops annotations, which end at the receiving postman.
			switch item := opened.Item.(type) {
			case *Parcel:
				item.Annotations = nil
			case *Reply:
				item.Annotations = nil
			}
			if payload := must(opened.Item.payload()); !sameJSON(t, payload, want.Item) {
				t.Errorf("got %s, want %s", payload, want.Item)
			}
		})
	}
}

// drops says an error as the vectors do: what was dropped, the kind not known, why unverified.
func drops(err error) (what, kind, why string) {
	var unverified *UnverifiedError
	var unknown *UnknownKindError
	var malformed *MalformedError
	switch {
	case errors.Is(err, ErrOwn):
		return "own", "", ""
	case errors.Is(err, ErrMisplaced):
		return "misplaced", "", ""
	case errors.As(err, &unverified):
		return "unverified", "", string(unverified.Why)
	case errors.As(err, &unknown):
		return "unknown_kind", unknown.Kind, ""
	case errors.As(err, &malformed):
		return "malformed", "", ""
	}
	return "", "", ""
}

func sameJSON(t *testing.T, a, b []byte) bool {
	t.Helper()
	var one, other any
	if err := errors.Join(json.Unmarshal(a, &one), json.Unmarshal(b, &other)); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(one, other)
}

// What schedr seals, this package seals the same, byte for byte, its signature too.
func TestEnvelopesAreSealedAsSchedrSealsThem(t *testing.T) {
	read := readWire(t)
	keys := map[string]*Key{
		read.Keys.Own.ID:  must(ParseKey([]byte(read.Keys.Own.PEM))),
		read.Keys.Peer.ID: must(ParseKey([]byte(read.Keys.Peer.PEM))),
	}
	sealed := 0
	for _, vector := range read.Envelopes {
		if !vector.Sealed {
			continue
		}
		sealed++
		h := vector.Headers
		signer := Signer{
			Key: keys[h[HeaderKeyID]], Federation: h[HeaderFederation], Postman: h[HeaderPostman],
			Topics: KafkaTopics(DefaultPrefix),
		}
		var envelope *Envelope
		var err error
		if kind, ok := h[HeaderKind]; ok {
			item := must(readItem(Kind(kind), vector.Payload))
			envelope, err = signer.SealItem(h[HeaderSender], item)
		} else {
			message := must(readMessage(vector.Payload))
			envelope, err = signer.SealMessage(h[HeaderSender], message)
		}
		if err != nil {
			t.Errorf("%s: %v", vector.Name, err)
			continue
		}
		if string(envelope.Payload) != string(vector.Payload) {
			t.Errorf("%s: payload\n%s, want\n%s", vector.Name, envelope.Payload, vector.Payload)
		}
		if envelope.Topic != vector.Topic {
			t.Errorf("%s: on %s, want %s", vector.Name, envelope.Topic, vector.Topic)
		}
		if !reflect.DeepEqual(envelope.Headers, h) {
			t.Errorf("%s: headers %v, want %v", vector.Name, envelope.Headers, h)
		}
	}
	if sealed < 12 {
		t.Errorf("only %d sealed vectors", sealed)
	}
}

func TestAnswersMergeAsSchedrMergesThem(t *testing.T) {
	for _, fold := range readWire(t).Folds {
		var answers []Answer
		for _, a := range fold.Answers {
			answers = append(answers, Answer{Said: a.Said, Reason: a.Reason, Copies: a.Copies})
		}
		if got := Merge(answers); len(got)+len(fold.Merged) > 0 && !reflect.DeepEqual(got, fold.Merged) {
			t.Errorf("%s: got %+v, want %+v", fold.Name, got, fold.Merged)
		}
	}
}

func TestParcelIDsAreComputedAsSchedrComputesThem(t *testing.T) {
	for _, v := range readWire(t).IDs {
		from := Sending{Run: v.Run, Task: v.Task, MapIndex: v.MapIndex, Cleanup: v.Cleanup}
		var got string
		switch v.By {
		case "node":
			got = from.ParcelID()
		case "key":
			got = from.ParcelIDForKey(v.Text)
		case "content":
			got = from.ParcelIDForContent([]byte(v.Text), v.Before)
		}
		if got != v.ID {
			t.Errorf("%+v: got %s", v, got)
		}
	}
}

// Receipts of one Parcel in any order: forward only, a final state as it is.
func TestAStateOnlyMovesForward(t *testing.T) {
	for _, c := range []struct {
		said []Said
		want State
	}{
		{nil, StateSending},
		{[]Said{SaidNotHere, SaidFull, "postponed"}, StateSending},
		{[]Said{SaidRefused}, StateRefused},
		{[]Said{SaidRefused, SaidDelivered, SaidRead}, StateRefused},
		{[]Said{SaidDelivered, SaidPartlyRead, SaidExpired, SaidRefused}, StatePartlyRead},
		{[]Said{SaidPartlyRead, SaidPartlyReadFinal, SaidRead}, StatePartlyReadFinal},
		{[]Said{SaidPartlyRead, SaidDelivered, SaidRead}, StateRead},
		{[]Said{SaidExpired, SaidRead}, StateExpired},
	} {
		state := StateSending
		for _, said := range c.said {
			if to, ok := said.State(); ok {
				state = state.Next(to)
			}
		}
		if state != c.want {
			t.Errorf("%v: got %s, want %s", c.said, state, c.want)
		}
	}
	if _, ok := Said("sending").State(); ok {
		t.Error("no receipt says sending")
	}
	if !AwaitsDelivered.MetBy(StateRefused) || AwaitsDelivered.MetBy(StateSending) ||
		AwaitsRead.MetBy(StatePartlyRead) || !AwaitsRead.MetBy(StateExpired) {
		t.Error("what a receipt waited for is met by")
	}
}

func TestWhatSchedrRefusesIsRefusedHere(t *testing.T) {
	signer := &Signer{
		Key: must(GenerateKey()), Federation: "acme", Postman: "bridge", Topics: KafkaTopics(DefaultPrefix),
	}
	good := func() *Parcel {
		return &Parcel{
			ID: NewID(), Addressee: Address{"other", "prod-eu"}, Depot: "orders", Deadline: time.Now(),
		}
	}
	if _, err := signer.SealItem("prod-us", good()); err != nil {
		t.Fatal(err)
	}
	deep := strings.Repeat("[", 101) + strings.Repeat("]", 101)
	many := map[string]string{}
	for i := range 33 {
		many["k"+strings.Repeat("x", i)] = ""
	}
	for name, spoil := range map[string]func(*Parcel){
		"an ID":               func(p *Parcel) { p.ID = "p1" },
		"an address":          func(p *Parcel) { p.Addressee.Sender = "prod/eu" },
		"no depot":            func(p *Parcel) { p.Depot = "" },
		"a depot":             func(p *Parcel) { p.Depot = "a..b" },
		"a key":               func(p *Parcel) { p.Key = "a‮b" },
		"a long key":          func(p *Parcel) { p.Key = strings.Repeat("k", 1025) },
		"a reference":         func(p *Parcel) { p.InReplyTo = "x" },
		"data not JSON":       func(p *Parcel) { p.Data = json.RawMessage("{") },
		"two data":            func(p *Parcel) { p.Data = json.RawMessage("1 2") },
		"deep data":           func(p *Parcel) { p.Data = json.RawMessage(deep) },
		"large data":          func(p *Parcel) { p.Data = json.RawMessage(`"` + strings.Repeat("x", 1<<20) + `"`) },
		"NUL in data":         func(p *Parcel) { p.Data = json.RawMessage(`{"a": ["\u0000"]}`) },
		"NUL in a field name": func(p *Parcel) { p.Data = json.RawMessage(`{"\u0000": 1}`) },
		"no deadline":         func(p *Parcel) { p.Deadline = time.Time{} },
		"many annotations":    func(p *Parcel) { p.Annotations = many },
		"an annotation":       func(p *Parcel) { p.Annotations = map[string]string{"a": strings.Repeat("v", 1025)} },
		"its name":            func(p *Parcel) { p.Annotations = map[string]string{"a b": ""} },
	} {
		parcel := good()
		spoil(parcel)
		if _, err := signer.SealItem("prod-us", parcel); err == nil {
			t.Errorf("%s: sealed", name)
		}
	}
	receipt := &Receipt{ParcelID: NewID(), Addressee: Address{"other", "prod-eu"}, Said: SaidDelivered, DAG: "a", At: time.Now()}
	if _, err := signer.SealItem("prod-us", receipt); err == nil {
		t.Error("a delivered receipt naming a DAG: sealed")
	}
	receipt.Said, receipt.Reason = SaidRefused, strings.Repeat("é", 201)
	if _, err := signer.SealItem("prod-us", receipt); err == nil {
		t.Error("a long reason: sealed")
	}
	receipt.Reason, receipt.DAG = "", "intake\nINJECTED"
	if _, err := signer.SealItem("prod-us", receipt); err == nil {
		t.Error("a DAG that isn't printable: sealed")
	}
	receipt.Said, receipt.DAG = SaidFull, "intake"
	if _, err := signer.SealItem("prod-us", receipt); err == nil {
		t.Error("a hint naming a DAG: sealed")
	}
	receipt.Said, receipt.Reason = SaidRefused, strings.Repeat("é", 200)
	if _, err := signer.SealItem("prod-us", receipt); err != nil {
		t.Error(err)
	}
	if _, err := signer.SealItem("prod us", receipt); err == nil {
		t.Error("a sender that is no name: sealed")
	}
}

func TestAKeyFileOthersCanReadIsRefused(t *testing.T) {
	path := t.TempDir() + "/key.pem"
	key := must(GenerateKey())
	if err := key.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	if read := must(ReadKey(path)); read.Public() != key.Public() {
		t.Error("another key read")
	}
	if err := key.WriteFile(path); err == nil {
		t.Error("a file written over")
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadKey(path); err == nil || !strings.Contains(err.Error(), "chmod 600") {
		t.Errorf("got %v", err)
	}
}

// However a key is printed, inside whatever: its fingerprint or an address, never its bytes.
func TestAKeyPrintsNoSecret(t *testing.T) {
	key := must(GenerateKey())
	type hidden struct{ key Key }
	type shown struct {
		Key     Key
		Pointer *Key
	}
	seed := key.private()[:8]
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%o"} {
		for _, value := range []any{key, *key, shown{*key, key}, &shown{*key, key}, hidden{*key}, &hidden{*key}, []Key{*key}} {
			text := fmt.Sprintf(verb, value)
			for _, format := range []string{"%v", "%d", "%x", "%X", "%o", "%#v", "%s"} {
				bytes := strings.Trim(fmt.Sprintf(format, seed), "[]{}")
				if len(bytes) > 4 && strings.Contains(text, bytes) {
					t.Errorf("%s of %T shows the key", verb, value)
				}
			}
		}
	}
	if text := fmt.Sprint(*key); !strings.Contains(text, key.Public().ID()) {
		t.Errorf("shown as %s", text)
	}
	if text := fmt.Sprint(Key{}); text != "schedr.Key(none)" {
		t.Errorf("no key shown as %s", text)
	}
	if _, err := (&Signer{Key: &Key{}, Federation: "a", Postman: "p", Topics: KafkaTopics("")}).SealItem("s",
		&Probe{ID: NewID(), Addressee: Address{"a", "b"}, Deadline: time.Now()}); err == nil {
		t.Error("sealed with no key")
	}
}

func TestDataTakesWhatSchedrSaysItTakes(t *testing.T) {
	for _, v := range readWire(t).Sizes {
		if got := must(measure([]byte(v.Data))).size; got != v.Size {
			t.Errorf("%s: got %d, want %d", v.Data, got, v.Size)
		}
	}
	escaped := json.RawMessage(`"` + strings.Repeat(`\u00e9`, 200_000) + `"`)
	if err := CheckData(escaped, 0); err != nil {
		t.Error(err)
	}
	if err := CheckData(json.RawMessage("[-0"+strings.Repeat(",-0", 249_999)+"]"), 0); err == nil {
		t.Error("data that grows over the limit as it is stored: taken")
	}
}

// What serde_json refuses or takes is refused or taken here: one signed payload reads alike.
func TestJSONIsReadAsSchedrReadsIt(t *testing.T) {
	for data, good := range map[string]bool{
		`1e400`: false, `-1e400`: false, `[1e308]`: true, `1e-400`: true, `12345678901234567890123`: true,
		`"\ud800"`: false, `"\udc00"`: false, `"\ud800\u0041"`: false, `"\ud83d\ude00"`: true, `"\\ud800"`: true,
		`{"a": "\u0000", "a": 0}`: true, `{"a": 0, "a": "\u0000"}`: false, `1 2`: false, `[1`: false, `{"a"}`: false,
		`{"\ud800": 1}`: false, `"\u00"`: false, "\"\xff\"": false,
	} {
		if err := CheckData(json.RawMessage(data), 0); (err == nil) != good {
			t.Errorf("%s: got %v", data, err)
		}
	}
	const probe = `"kind": "probe", "to_federation": "a", "to_sender": "b", "deadline": "2026-12-17T10:00:00Z"`
	const receipt = `"kind": "receipt", "to_federation": "a", "to_sender": "b", "parcel_id": "p", "said": "read",
		"at": "2026-12-17T10:00:00Z"`
	for payload, good := range map[string]bool{
		`{` + probe + `, "id": "p", "newer": 1, "newer": 2}`:             true,
		`{` + probe + `, "id": "p", "id": "q"}`:                          false,
		`{` + probe + `, "id": "p"} {}`:                                  false,
		`{` + probe + `, "id": "\ud800"}`:                                false,
		`{` + receipt + `, "dag": ""}`:                                   false,
		`{` + receipt + `, "dag": null, "reason": "", "annotations": 3}`: true,
		`{` + receipt + `, "dag": "a"}`:                                  true,
	} {
		if _, err := UnmarshalItem([]byte(payload)); (err == nil) != good {
			t.Errorf("%s: got %v", payload, err)
		}
	}
}

func TestNewIDsAreUUIDsInOrder(t *testing.T) {
	first := NewID()
	time.Sleep(2 * time.Millisecond)
	second := NewID()
	if !isUUID(first) || first[14] != '7' || first >= second {
		t.Errorf("%s, %s", first, second)
	}
}

// A verified peer's words are still checked: what it signs goes into logs, keys and IDs here.
func TestAVerifiedPeerSignsNoNonsense(t *testing.T) {
	key := must(GenerateKey())
	topics := RabbitMQTopics(DefaultPrefix)
	reader := must(NewReader(topics, "acme", "p", nil, []Peer{{Name: "other", Keys: []PublicKey{key.Public()}}}))
	signed := func(topic, sender, payload string, kind Kind) *Envelope {
		envelope := &Envelope{Topic: topic, Payload: []byte(payload), Headers: map[string]string{
			HeaderFederation: "other", HeaderSender: sender, HeaderPostman: "p", HeaderKeyID: key.Public().ID(),
		}}
		if kind != "" {
			envelope.Headers[HeaderKind] = string(kind)
		}
		envelope.Headers[HeaderSignature] = base64.StdEncoding.EncodeToString(key.sign(envelope.SignedBytes()))
		return envelope
	}
	const id = `"id": "0193a000-0000-7000-8000-000000000001"`
	const at = `, "at": "2026-12-17T10:00:00Z"}`
	for name, c := range map[string]struct {
		topic, sender, payload string
		good                   bool
	}{
		"as it should be": {"schedr-orders.paid", "prod", `{` + id + `, "name": "orders.paid", "key": "k"` + at, true},
		"a sender":        {"schedr-orders.paid", "bad\nname", `{` + id + `, "name": "orders.paid", "key": "k"` + at, false},
		"a key":           {"schedr-orders.paid", "prod", `{` + id + `, "name": "orders.paid", "key": "a\u202eb"` + at, false},
		"an ID":           {"schedr-orders.paid", "prod", `{"id": "m", "name": "orders.paid", "key": "k"` + at, false},
		"a name":          {"schedr-a b", "prod", `{` + id + `, "name": "a b", "key": "k"` + at, false},
		"its first part":  {"schedr-orders", "prod", `{` + id + `, "name": "orders.paid", "key": "k"` + at, false},
	} {
		if opened, err := reader.OpenMessage(signed(c.topic, c.sender, c.payload, "")); (err == nil) != c.good {
			t.Errorf("%s: got %+v, %v", name, opened, err)
		}
	}
	probe := `{"kind": "probe", ` + id + `, "to_federation": "acme", "to_sender": "b", "deadline": "2026-12-17T10:00:00Z"}`
	receipt := `{"kind": "receipt", "parcel_id": "0193a000-0000-7000-8000-000000000001", "said": "read",
		"to_federation": "acme", "to_sender": "b"` + at
	for postman, good := range map[string]bool{"p": true, "": false, "p\nINJECTED": false} {
		envelope := signed(topics.Parcels("acme"), "prod", receipt, KindReceipt)
		envelope.Headers[HeaderPostman] = postman
		envelope.Headers[HeaderSignature] = base64.StdEncoding.EncodeToString(key.sign(envelope.SignedBytes()))
		if _, err := reader.OpenItem(envelope); (err == nil) != good {
			t.Errorf("a receipt from postman %q: got %v", postman, err)
		}
	}
	for sender, good := range map[string]bool{"prod": true, "bad\nname": false} {
		if _, err := reader.OpenItem(signed(topics.Parcels("acme"), sender, probe, KindProbe)); (err == nil) != good {
			t.Errorf("%q: got %v", sender, err)
		}
	}
}

func TestTimesAreReadAsSchedrReadsThem(t *testing.T) {
	for written, want := range readWire(t).Times {
		message, err := readMessage([]byte(`{"id": "m", "name": "a", "key": "k", "at": "` + written + `"}`))
		if err != nil || !message.At.Equal(want) {
			t.Errorf("%s: got %v, %v, want %s", written, message, err, want)
		}
	}
	for _, written := range []string{
		"2026-12-17T10:00:61Z", "2026-12-17T10:00:00.1234567890Z", "2026-12-17T10:00:00+00:60", "2026-12-17T1:00:00Z",
		"2026-12-17T10:00Z", "2026-12-17T10:00:00", "2026-13-17T10:00:00Z", "", "2026-12-17T10:00:00,5Z",
	} {
		if at, err := parseTime(written); err == nil {
			t.Errorf("%s: got %s", written, at)
		}
	}
}

// Two spellings of an ID are one; annotations that can be read two ways are none.
func TestWhatIsReadIsOneThing(t *testing.T) {
	const want = "0193a000-0000-7000-8000-00000000000a"
	for _, id := range []string{
		want, strings.ToUpper(want), "{" + want + "}", "urn:uuid:" + want, strings.ReplaceAll(want, "-", ""),
	} {
		item := must(UnmarshalItem([]byte(`{"kind": "probe", "id": "` + id +
			`", "to_federation": "a", "to_sender": "b", "deadline": "2026-12-17T10:00:00Z"}`)))
		if item.About() != want {
			t.Errorf("%s: got %s", id, item.About())
		}
	}
	for annotations, want := range map[string]map[string]string{
		`{"route": "a"}`:               {"route": "a"},
		`{"route": "a", "route": "b"}`: nil,
		`{"route": 1}`:                 nil,
		`[]`:                           nil,
		`null`:                         nil,
	} {
		message := must(readMessage([]byte(`{"id": "m", "name": "a", "key": "k", "at": "2026-12-17T10:00:00Z",
			"annotations": ` + annotations + `}`)))
		if !reflect.DeepEqual(message.Annotations, want) {
			t.Errorf("%s: got %v", annotations, message.Annotations)
		}
	}
}
