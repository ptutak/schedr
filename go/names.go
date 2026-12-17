package schedr

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The limits schedr keeps, for what is sent to it.
const (
	// MaxDataSize is the most bytes of JSON a message's or a Parcel's data takes by default
	// (`[events] max_size`); a deployment may be configured with another.
	MaxDataSize = 1 << 20
	// MaxDataDepth is how deep data may be nested.
	MaxDataDepth = 100
	// MaxNameLength is the most characters of a federation's, a sender's, a depot's, an event's
	// or an annotation's name.
	MaxNameLength = 200
	// MaxKeyLength is the most bytes of a message's or a Parcel's key.
	MaxKeyLength = 1024
	// MaxAnnotations is how many annotations one may carry.
	MaxAnnotations = 32
	// MaxAnnotationSize is the most bytes of an annotation's value.
	MaxAnnotationSize = 1024
	// MaxReasonLength is the most characters of a receipt's reason.
	MaxReasonLength = 200
)

// Address names a deployment: its federation and its sender name (`[messages] sender`), written
// `acme-eu/prod-eu`. Several deployments may share one, each then taking what is sent to it.
type Address struct {
	Federation string
	Sender     string
}

// ParseAddress reads `federation/sender`.
func ParseAddress(text string) (Address, error) {
	federation, sender, _ := strings.Cut(text, "/")
	address := Address{Federation: federation, Sender: sender}
	if err := address.Validate(); err != nil {
		return Address{}, err
	}
	return address, nil
}

// Validate says what is wrong with the address, if anything.
func (a Address) Validate() error {
	if !isName(a.Federation) || !isName(a.Sender) {
		return fmt.Errorf("schedr: %q isn't an address: `federation/sender`, names of ASCII "+
			"letters, digits, `-` and `_`", a.String())
	}
	return nil
}

// String is `federation/sender`.
func (a Address) String() string { return a.Federation + "/" + a.Sender }

// MarshalText writes `federation/sender`.
func (a Address) MarshalText() ([]byte, error) { return []byte(a.String()), nil }

// UnmarshalText reads `federation/sender`.
func (a *Address) UnmarshalText(text []byte) error {
	address, err := ParseAddress(string(text))
	if err != nil {
		return err
	}
	*a = address
	return nil
}

// isName says whether text names a federation, a sender or a postman.
func isName(text string) bool {
	if text == "" || len(text) > MaxNameLength {
		return false
	}
	for i := range len(text) {
		if !isNameByte(text[i]) {
			return false
		}
	}
	return true
}

func isNameByte(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '-' || c == '_'
}

// checkDotted says what is wrong with an event's, a depot's or an annotation's name: names of ASCII
// letters, digits, `-` and `_` joined by dots.
func checkDotted(what, text string) error {
	if len(text) <= MaxNameLength {
		valid := true
		for part := range strings.SplitSeq(text, ".") {
			valid = valid && isName(part)
		}
		if valid {
			return nil
		}
	}
	return fmt.Errorf("schedr: %s %q: ASCII letters, digits, `-` and `_`, in parts joined by "+
		"dots, at most %d characters", what, text, MaxNameLength)
}

// checkKey says what is wrong with a message's or a Parcel's key.
func checkKey(key string) error {
	if key == "" || len(key) > MaxKeyLength || !utf8.ValidString(key) || strings.ContainsFunc(key, actsOnDisplay) {
		return fmt.Errorf("schedr: a key has 1 to %d bytes and no control, line-separator or "+
			"bidirectional characters, got %d bytes", MaxKeyLength, len(key))
	}
	return nil
}

// actsOnDisplay says whether a character acts on how text shows rather than showing.
func actsOnDisplay(c rune) bool {
	switch {
	case unicode.IsControl(c), c == '\u2028', c == '\u2029', c == '\u200e', c == '\u200f':
		return true
	case '\u202a' <= c && c <= '\u202e', '\u2066' <= c && c <= '\u2069':
		return true
	}
	return false
}

// CheckAnnotations says what is wrong with annotations to send, if anything: at most
// [MaxAnnotations], named as events are, each value a text of at most [MaxAnnotationSize] bytes.
func CheckAnnotations(annotations map[string]string) error {
	if len(annotations) > MaxAnnotations {
		return fmt.Errorf("schedr: %d annotations, over the %d allowed", len(annotations), MaxAnnotations)
	}
	for name, value := range annotations {
		if err := checkDotted("annotation", name); err != nil {
			return err
		}
		if len(value) > MaxAnnotationSize {
			return fmt.Errorf("schedr: annotation %q: its value is %d bytes, over the %d allowed",
				name, len(value), MaxAnnotationSize)
		}
		if !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
			return fmt.Errorf("schedr: annotation %q: its value isn't text schedr stores (UTF-8, no "+
				"NUL)", name)
		}
	}
	return nil
}

// CheckReason says what is wrong with a receipt's reason, if anything.
func CheckReason(reason string) error { return checkPrintable("reason", reason) }

func checkPrintable(what, text string) error {
	if !utf8.ValidString(text) || utf8.RuneCountInString(text) > MaxReasonLength ||
		strings.ContainsFunc(text, unicode.IsControl) {
		return fmt.Errorf("schedr: a %s is printable, at most %d characters", what, MaxReasonLength)
	}
	return nil
}
