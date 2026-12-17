package schedr

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

// encode writes value's JSON as schedr writes it: compact, nothing escaped for HTML.
func encode(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// fields are an object's fields as they are named. Not encoding/json's reading into a struct, which
// takes `ID` for `id` and the last of two fields of one name: what two readers of one signed payload
// would then take for different things.
type fields struct {
	values map[string]json.RawMessage
	// twice are the names given twice: an error for a field that is read, nothing for one that
	// isn't known here.
	twice map[string]bool
}

func readFields(payload []byte) (*fields, error) {
	if err := checkText(payload); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	start, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if start != json.Delim('{') {
		return nil, errors.New("it isn't an object")
	}
	read := &fields{values: map[string]json.RawMessage{}, twice: map[string]bool{}}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name, _ := token.(string)
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		if _, twice := read.values[name]; twice {
			read.twice[name] = true
		}
		read.values[name] = value
	}
	if _, err := decoder.Token(); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("something follows the object")
	}
	return read, nil
}

// get is a field that is known here, and whether it is there.
func (f *fields) get(name string) (json.RawMessage, bool, error) {
	if f.twice[name] {
		return nil, false, fmt.Errorf("it has two fields `%s`", name)
	}
	value, ok := f.values[name]
	return value, ok, nil
}

// text reads a field that must be a string.
func (f *fields) text(name string, into *string) error {
	value, ok, err := f.get(name)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("it has no `%s`", name)
	}
	if len(value) == 0 || value[0] != '"' {
		return fmt.Errorf("its `%s` isn't a string", name)
	}
	return json.Unmarshal(value, into)
}

// optional reads a field that may be missing or null.
func (f *fields) optional(name string, into *string) error {
	value, ok, err := f.get(name)
	if err != nil {
		return err
	}
	if !ok || string(value) == "null" {
		return nil
	}
	return f.text(name, into)
}

// named is optional, for a field that is never empty: an empty one isn't none. (An empty `dag` would
// make a copy's receipt the Parcel's own.)
func (f *fields) named(name string, into *string) error {
	if err := f.optional(name, into); err != nil {
		return err
	}
	if value := f.values[name]; *into == "" && len(value) > 0 && string(value) != "null" {
		return fmt.Errorf("its `%s` is empty", name)
	}
	return nil
}

// uuid reads a UUID in whatever form, kept as schedr writes one: two spellings of an ID are one. What
// isn't one stays as it is, for Validate to refuse.
func (f *fields) uuid(name string, into *string, needed bool) error {
	read := f.named
	if needed {
		read = f.text
	}
	if err := read(name, into); err != nil {
		return err
	}
	*into = canonicalUUID(*into)
	return nil
}

// time reads a field that must be a time.
func (f *fields) time(name string, into *time.Time) error {
	var written string
	if err := f.text(name, &written); err != nil {
		return err
	}
	at, err := parseTime(written)
	if err != nil {
		return fmt.Errorf("its `%s` isn't a time: %w", name, err)
	}
	*into = at.UTC()
	return nil
}

// rfc3339 is a time as RFC 3339 has it, to the nanosecond. time.Parse alone takes more: one digit for the
// hour, more digits than it keeps.
var rfc3339 = regexp.MustCompile(`^\d{4}-\d\d-\d\d[Tt ]\d\d:\d\d:\d\d(\.\d{1,9})?([Zz]|[+-]\d\d:[0-5]\d)$`)

// parseTime reads RFC 3339, which allows small letters, a space and a leap second: the second before it,
// as schedr takes one.
func parseTime(written string) (time.Time, error) {
	if !rfc3339.MatchString(written) {
		return time.Time{}, fmt.Errorf("%q isn't as RFC 3339 has it", written)
	}
	const date, seconds = len("2006-01-02"), len("2006-01-02T15:04:")
	written = strings.ToUpper(written[:date] + "T" + written[date+1:])
	if written[seconds:seconds+2] == "60" {
		written = written[:seconds] + "59" + written[seconds+2:]
	}
	return time.Parse(time.RFC3339Nano, written)
}

// data reads the data, null when there is none and it needn't be there.
func (f *fields) data(into *json.RawMessage, needed bool) error {
	value, ok, err := f.get("data")
	switch {
	case err != nil:
		return err
	case ok:
		// What schedr's JSON reader can't read is no item there either.
		if _, err := measure(value); err != nil {
			return err
		}
		*into = value
	case needed:
		return errors.New("it has no `data`")
	default:
		*into = json.RawMessage("null")
	}
	return nil
}

// annotations reads the annotations, for programs carrying what they read. What isn't texts by name
// is left out: nothing depends on annotations, so they fail nothing.
func (f *fields) annotations() map[string]string {
	given, err := readFields(f.values["annotations"])
	if err != nil || f.twice["annotations"] || len(given.twice) > 0 || len(given.values) == 0 {
		return nil
	}
	read := map[string]string{}
	for name := range given.values {
		var value string
		if given.text(name, &value) != nil {
			return nil
		}
		read[name] = value
	}
	return read
}

// CheckData says what keeps data from being a message's or a Parcel's, if anything: JSON that takes at
// most most bytes as schedr writes it ([MaxDataSize] for 0), nested at most [MaxDataDepth] deep, no text holding NUL. No data
// at all is null.
func CheckData(data json.RawMessage, most int) error {
	if len(data) == 0 {
		return nil
	}
	if most == 0 {
		most = MaxDataSize
	}
	if err := checkText(data); err != nil {
		return fmt.Errorf("schedr: the data: %w", err)
	}
	read, err := measure(data)
	switch {
	case err != nil:
		return fmt.Errorf("schedr: the data %w", err)
	case read.nul:
		return errors.New("schedr: the data has a text holding NUL, which can't be stored")
	case read.size > most:
		return fmt.Errorf("schedr: the data is %d bytes, over the %d taken", read.size, most)
	case read.depth > MaxDataDepth:
		return fmt.Errorf("schedr: the data is nested deeper than %d levels", MaxDataDepth)
	}
	return nil
}

// mostWireDepth is how deep schedr's JSON reader goes into the data of what is on a bus: 127 levels, the
// payload's own among them.
const mostWireDepth = 126

// measured is a JSON value as schedr keeps it, which its limits are on: no spaces, no escapes but the
// ones needed, a number as a 64-bit one, the last of two fields of one name.
type measured struct {
	// size is the bytes it takes, depth how many arrays and objects are in one another.
	size, depth int
	// nul says a text in it holds NUL.
	nul bool
}

// measure reads data as schedr does. Its error completes "the data": what keeps schedr from reading it.
func measure(data []byte) (measured, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	read, err := measureNext(decoder, 0)
	if err != nil {
		return measured{}, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return measured{}, errors.New("isn't one JSON value")
	}
	return read, nil
}

// measureNext reads the next value, above levels deep.
func measureNext(decoder *json.Decoder, above int) (measured, error) {
	token, err := decoder.Token()
	if err != nil {
		return measured{}, fmt.Errorf("isn't JSON: %w", err)
	}
	switch token := token.(type) {
	case json.Number:
		size, err := numberSize(token.String())
		return measured{size: size}, err
	case string:
		return measuredText(token), nil
	case bool:
		return measured{size: len(strconv.FormatBool(token))}, nil
	case nil:
		return measured{size: len("null")}, nil
	}
	if above == mostWireDepth {
		return measured{}, fmt.Errorf("is nested deeper than %d levels", mostWireDepth)
	}
	// Its brackets, and a comma after each but the last.
	whole, count := measured{size: len("[]")}, 0
	add := func(part measured) {
		whole.size += part.size
		whole.depth = max(whole.depth, part.depth)
		whole.nul = whole.nul || part.nul
	}
	if token == json.Delim('[') {
		for ; decoder.More(); count++ {
			item, err := measureNext(decoder, above+1)
			if err != nil {
				return measured{}, err
			}
			add(item)
		}
	} else {
		fields := map[string]measured{}
		for decoder.More() {
			name, err := decoder.Token()
			if err != nil {
				return measured{}, fmt.Errorf("isn't JSON: %w", err)
			}
			if fields[name.(string)], err = measureNext(decoder, above+1); err != nil {
				return measured{}, err
			}
		}
		for name, value := range fields {
			add(measuredText(name))
			add(value)
		}
		count = len(fields)
		whole.size += count * len(":")
	}
	if _, err := decoder.Token(); err != nil {
		return measured{}, fmt.Errorf("isn't JSON: %w", err)
	}
	whole.size += max(count-1, 0) * len(",")
	whole.depth++
	return whole, nil
}

func measuredText(text string) measured {
	return measured{size: textSize(text), nul: strings.ContainsRune(text, 0)}
}

// numberSize is a number's size as schedr writes it: an integer of 64 bits as it is, another as the
// shortest decimal of the 64-bit float it is read as.
func numberSize(text string) (int, error) {
	if !strings.ContainsAny(text, ".eE") && text != "-0" {
		_, signed := strconv.ParseInt(text, 10, 64)
		_, unsigned := strconv.ParseUint(text, 10, 64)
		if signed == nil || unsigned == nil {
			return len(text), nil
		}
	}
	number, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, fmt.Errorf("has a number too large: %s", text)
	}
	size := 0
	if math.Signbit(number) {
		size, number = 1, -number
	}
	if number == 0 {
		return size + len("0.0"), nil
	}
	digits, exponent, _ := strings.Cut(strconv.FormatFloat(number, 'e', -1, 64), "e")
	count := len(strings.Replace(digits, ".", "", 1))
	tens, err := strconv.Atoi(exponent)
	if err != nil {
		return 0, err
	}
	// point is how many digits stand before the decimal point.
	switch point := tens + 1; {
	case point >= count && point <= 16:
		return size + point + len(".0"), nil
	case point > 0 && point <= 16:
		return size + count + len("."), nil
	case point > -5 && point <= 0:
		return size + len("0.") - point + count, nil
	case count > 1:
		count += len(".")
	}
	// 1e+17, 1e-7.
	return size + count + len("e+") + len(strings.TrimPrefix(strconv.Itoa(tens), "-")), nil
}

// textSize is a text's size as schedr writes it, its quotes and the escapes it needs among it.
func textSize(text string) int {
	size := len(text) + 2
	for i := range len(text) {
		switch c := text[i]; {
		case c == '"', c == '\\', c == '\b', c == '\f', c == '\n', c == '\r', c == '\t':
			size++
		case c < ' ':
			size += len(`\u0000`) - 1
		}
	}
	return size
}

// checkText says what keeps JSON text from being read alike everywhere: bytes that aren't UTF-8, and
// an escaped half of a surrogate pair without the other, which encoding/json would replace.
func checkText(text []byte) error {
	if !utf8.Valid(text) {
		return errors.New("it isn't UTF-8")
	}
	for i := 0; i < len(text); i++ {
		if text[i] != '\\' {
			continue
		}
		i++
		unit, ok := escaped(text, i)
		if !ok || !utf16.IsSurrogate(unit) {
			continue
		}
		second, ok := escaped(text, i+6)
		if !ok || text[i+5] != '\\' || utf16.DecodeRune(unit, second) == utf8.RuneError {
			return errors.New("it has half of an escaped character (a lone surrogate)")
		}
		i += 10
	}
	return nil
}

// escaped reads `uXXXX` at i.
func escaped(text []byte, i int) (rune, bool) {
	if i+5 > len(text) || text[i] != 'u' {
		return 0, false
	}
	unit, err := strconv.ParseUint(string(text[i+1:i+5]), 16, 16)
	return rune(unit), err == nil
}

// decode64 reads base64 as schedr does: padded, nothing left over, no line breaks let through.
func decode64(text string) ([]byte, error) {
	if strings.ContainsAny(text, "\r\n") {
		return nil, errors.New("base64 holding a line break")
	}
	return base64.StdEncoding.Strict().DecodeString(text)
}
