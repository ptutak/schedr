// Package postmanconfig writes the configuration of a schedr-postman: `[postman]` with its
// deployments, its buses and its peers, for a program that sets one up.
package postmanconfig

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"

	schedr "github.com/ptutak/schedr/go"
)

// Postman is `[postman]`.
type Postman struct {
	// ID tells it from the federation's other postmen; its copies share it.
	ID string
	// Federation is the one whose deployments it serves.
	Federation string
	// KeyFile is where its private key is (schedr.Key.WriteFile); needed to send over a bus.
	KeyFile string
	// Deployments are those it serves.
	Deployments []Deployment
	// Buses are those between federations; none for a federation on its own.
	Buses []Bus
	// Peers are the other federations it trusts.
	Peers []schedr.Peer
	// ViewPort is its own view's port, 8085 for 0; ViewTokenFile the token to read it with.
	ViewPort      uint16
	ViewTokenFile string
}

// Deployment is one `[[postman.deployments]]`.
type Deployment struct {
	Name string
	// URL is its mailbox port's.
	URL string
	// TokenFile holds its mailbox token, if it asks for one.
	TokenFile string
}

// Bus is one `[[postman.buses]]`: Kafka or RabbitMQ, the other nil.
type Bus struct {
	Name string
	// Prefix starts every topic and routing key, `schedr-` when empty.
	Prefix string
	// Kafka holds librdkafka's properties, `bootstrap.servers` among them. One that is a secret is
	// given by a file holding it, its name ending with `_file`: `sasl.password_file`.
	Kafka    map[string]string
	RabbitMQ *RabbitMQ
}

// RabbitMQ says how to reach one.
type RabbitMQ struct {
	// URL is amqp:// or amqps://, its user in it, no password.
	URL string
	// PasswordFile holds the password.
	PasswordFile string
}

// TOML is the configuration as schedr-postman reads it, or what is wrong with it.
func (p *Postman) TOML() ([]byte, error) {
	if err := p.validate(); err != nil {
		return nil, err
	}
	var out strings.Builder
	set := func(key, value string) {
		if value != "" {
			fmt.Fprintf(&out, "%s = %s\n", key, quoted(value))
		}
	}
	out.WriteString("[postman]\n")
	set("id", p.ID)
	set("federation", p.Federation)
	set("key_file", p.KeyFile)
	if p.ViewPort != 0 {
		fmt.Fprintf(&out, "view_port = %d\n", p.ViewPort)
	}
	set("view_token_file", p.ViewTokenFile)
	for _, deployment := range p.Deployments {
		out.WriteString("\n[[postman.deployments]]\n")
		set("name", deployment.Name)
		set("url", deployment.URL)
		set("token_file", deployment.TokenFile)
	}
	for _, peer := range p.Peers {
		out.WriteString("\n[[postman.peers]]\n")
		set("name", peer.Name)
		keys := make([]string, len(peer.Keys))
		for i, key := range peer.Keys {
			keys[i] = quoted(key.String())
		}
		fmt.Fprintf(&out, "keys = [%s]\n", strings.Join(keys, ", "))
	}
	for _, bus := range p.Buses {
		out.WriteString("\n[[postman.buses]]\n")
		set("name", bus.Name)
		if bus.RabbitMQ != nil {
			set("kind", "rabbitmq")
			set("prefix", bus.Prefix)
			out.WriteString("[postman.buses.rabbitmq]\n")
			set("url", bus.RabbitMQ.URL)
			set("password_file", bus.RabbitMQ.PasswordFile)
			continue
		}
		set("kind", "kafka")
		set("prefix", bus.Prefix)
		out.WriteString("[postman.buses.kafka]\n")
		for _, property := range slices.Sorted(maps.Keys(bus.Kafka)) {
			fmt.Fprintf(&out, "%s = %s\n", quoted(property), quoted(bus.Kafka[property]))
		}
	}
	return []byte(out.String()), nil
}

func (p *Postman) validate() error {
	if err := (schedr.Address{Federation: p.Federation, Sender: p.ID}).Validate(); err != nil {
		return fmt.Errorf("postmanconfig: the federation %q and the id %q are names of ASCII letters, "+
			"digits, `-` and `_`", p.Federation, p.ID)
	}
	if len(p.Buses) > 0 && p.KeyFile == "" {
		return errors.New("postmanconfig: a bus needs a KeyFile to sign with")
	}
	for _, deployment := range p.Deployments {
		if deployment.Name == "" || deployment.URL == "" {
			return errors.New("postmanconfig: a deployment has a Name and a URL")
		}
	}
	for _, peer := range p.Peers {
		if peer.Name == "" || len(peer.Keys) == 0 {
			return errors.New("postmanconfig: a peer has a Name and a key or more")
		}
	}
	for _, bus := range p.Buses {
		if bus.Name == "" || (bus.RabbitMQ == nil) == (len(bus.Kafka) == 0) {
			return errors.New("postmanconfig: a bus has a Name, and Kafka or RabbitMQ")
		}
		if err := bus.validate(); err != nil {
			return err
		}
	}
	return nil
}

// validate refuses what schedr-postman refuses: a secret written in the configuration.
func (b *Bus) validate() error {
	if b.RabbitMQ != nil {
		at, err := url.Parse(b.RabbitMQ.URL)
		if err != nil || at.Scheme != "amqp" && at.Scheme != "amqps" {
			// Its own words may repeat the URL, a password in it.
			return fmt.Errorf("postmanconfig: bus %q: its URL isn't an amqp:// or amqps:// one", b.Name)
		}
		if _, given := at.User.Password(); given {
			return fmt.Errorf("postmanconfig: bus %q: its URL holds a password: put it in PasswordFile", b.Name)
		}
		return nil
	}
	if b.Kafka["bootstrap.servers"] == "" {
		return fmt.Errorf("postmanconfig: bus %q: Kafka needs `bootstrap.servers`", b.Name)
	}
	for property := range b.Kafka {
		if isSecret(property) {
			return fmt.Errorf("postmanconfig: bus %q: `%s` is a secret: put it in a file and give `%s_file`",
				b.Name, property, property)
		}
	}
	return nil
}

func isSecret(property string) bool {
	if strings.HasSuffix(property, "_file") {
		return false
	}
	for _, word := range []string{"password", "secret", "passphrase"} {
		if strings.Contains(property, word) {
			return true
		}
	}
	return strings.HasSuffix(property, "key.pem") || property == "sasl.oauthbearer.config" ||
		property == "sasl.jaas.config"
}

// quoted is a TOML basic string.
func quoted(text string) string {
	var out strings.Builder
	out.WriteByte('"')
	for _, c := range text {
		switch {
		case c == '"' || c == '\\':
			out.WriteByte('\\')
			out.WriteRune(c)
		case c < 0x20 || c == 0x7f:
			fmt.Fprintf(&out, "\\u%04X", c)
		default:
			out.WriteRune(c)
		}
	}
	out.WriteByte('"')
	return out.String()
}
