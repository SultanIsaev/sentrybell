package rules

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"sentrybell/internal/indicator"
)

const EvalPrefix = "EVAL:"

var symbolPattern = regexp.MustCompile(`^[A-Z0-9][A-Z0-9._:/^=+!-]{0,63}$`)

type Definition struct {
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

type Rule struct {
	ID string `json:"rule_id"`
	Definition
	User             string           `json:"-"`
	Compiled         *Condition       `json:"-"`
	Daily            bool             `json:"-"`
	News             *NewsCondition   `json:"-"`
	CreatedAt        time.Time        `json:"-"`
	CrossingStart    map[string]int64 `json:"-"`
	StreamIndicators []Indicator      `json:"-"`
}

func (r Rule) IsStream() bool { return !r.Daily && r.News == nil }

type Condition struct {
	branches []*Condition
	any      bool
	op       string
	left     operand
	right    operand
}

type Indicator struct {
	Name     string
	Field    string
	Options  string
	Interval string
	Config   indicator.Config
	Key      string
}

type operand struct {
	value     float64
	price     bool
	indicator *Indicator
	field     Field
}

type Observation struct {
	Price      float64
	Valid      bool
	Indicators map[Indicator]float64
	Fields     map[Field]float64
}

func (o operand) resolve(observation Observation) (float64, bool) {
	if o.price {
		return observation.Price, observation.Valid
	}
	if o.indicator != nil {
		value, ok := observation.Indicators[*o.indicator]
		return value, ok
	}
	if o.field != "" {
		value, ok := observation.Fields[o.field]
		return value, ok
	}
	return o.value, true
}

// Match is pure. All comparisons see the same pair of observations, so a
// short-circuited branch cannot retain an old price for its next crossing.
func (c *Condition) Match(previous, current Observation) bool {
	if c.branches != nil {
		for _, branch := range c.branches {
			if branch.Match(previous, current) == c.any {
				return c.any
			}
		}
		return !c.any
	}
	left, leftOK := c.left.resolve(current)
	right, rightOK := c.right.resolve(current)
	if !leftOK || !rightOK {
		return false
	}
	switch c.op {
	case "gt":
		return left > right
	case "gte":
		return left >= right
	case "lt":
		return left < right
	case "lte":
		return left <= right
	case "crosses_above", "crosses_below":
		prevLeft, prevLeftOK := c.left.resolve(previous)
		prevRight, prevRightOK := c.right.resolve(previous)
		if !previous.Valid || !prevLeftOK || !prevRightOK {
			return false
		}
		if c.op == "crosses_above" {
			return prevLeft <= prevRight && left > right
		}
		return prevLeft >= prevRight && left < right
	}
	return false
}

// Values returns each comparison's operands at firing time, in tree order.
func (c *Condition) Values(current Observation) any {
	var comparisons [][2]float64
	c.collectValues(current, &comparisons)
	return struct {
		Price       float64      `json:"price"`
		Comparisons [][2]float64 `json:"comparisons"`
	}{current.Price, comparisons}
}

func (c *Condition) collectValues(current Observation, comparisons *[][2]float64) {
	if c.branches != nil {
		for _, branch := range c.branches {
			branch.collectValues(current, comparisons)
		}
		return
	}
	left, leftOK := c.left.resolve(current)
	right, rightOK := c.right.resolve(current)
	if leftOK && rightOK {
		*comparisons = append(*comparisons, [2]float64{left, right})
	}
}

// Indicators returns the unique data series required by a compiled condition.
func (c *Condition) Indicators() []Indicator {
	var indicators []Indicator
	seen := make(map[Indicator]bool)
	c.visitOperands(func(operand operand) {
		spec := operand.indicator
		if spec != nil && !seen[*spec] {
			seen[*spec] = true
			indicators = append(indicators, *spec)
		}
	})
	return indicators
}

func (c *Condition) visitOperands(visit func(operand)) {
	if c.branches != nil {
		for _, branch := range c.branches {
			branch.visitOperands(visit)
		}
		return
	}
	visit(c.left)
	visit(c.right)
}

func Symbol(input string) (string, error) {
	symbol := strings.ToUpper(strings.TrimSpace(input))
	if !symbolPattern.MatchString(symbol) || symbol == EvalPrefix {
		return "", errors.New("symbol must contain 1 to 64 ticker characters")
	}
	return symbol, nil
}

func Compile(def Definition) (Rule, error) {
	def.Name = strings.TrimSpace(def.Name)
	if len(def.Name) == 0 || len(def.Name) > 200 || strings.ContainsRune(def.Name, 0) {
		return Rule{}, errors.New("name must contain 1 to 200 bytes of text without NUL")
	}
	if len(def.Symbols) == 0 || len(def.Symbols) > 64 {
		return Rule{}, errors.New("symbols must contain 1 to 64 tickers")
	}
	symbols := make([]string, 0, len(def.Symbols))
	for i, input := range def.Symbols {
		symbol, err := Symbol(input)
		if err != nil {
			return Rule{}, fmt.Errorf("symbols[%d]: %w", i, err)
		}
		if !slices.Contains(symbols, symbol) {
			symbols = append(symbols, symbol)
		}
	}
	def.Symbols = symbols
	news, err := compileNews(def.Condition, symbols)
	if err != nil || news != nil {
		return Rule{Definition: def, News: news}, err
	}
	var nodes int
	var daily bool
	condition, err := compileCondition(def.Condition, "condition", 1, &nodes, &daily)
	if err != nil {
		return Rule{}, err
	}
	stream := slices.DeleteFunc(condition.Indicators(), func(spec Indicator) bool { return spec.Interval == "1day" })
	if daily && len(stream) > 0 {
		return Rule{}, errors.New("stream indicators cannot be combined with daily indicators or fundamental fields")
	}
	if daily {
		for _, symbol := range symbols {
			if strings.HasPrefix(symbol, EvalPrefix) {
				return Rule{}, errors.New("daily conditions require market symbols")
			}
		}
	}
	return Rule{Definition: def, Compiled: condition, Daily: daily, StreamIndicators: stream}, nil
}

func compileCondition(data json.RawMessage, path string, depth int, nodes *int, daily *bool) (*Condition, error) {
	(*nodes)++
	if depth > 64 || *nodes > 256 {
		return nil, errors.New("condition exceeds 64 levels or 256 nodes")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || len(obj) == 0 {
		return nil, fmt.Errorf("%s must be a condition object", path)
	}
	if _, exists := obj["news"]; exists {
		return nil, fmt.Errorf("%s.news must be the entire rule condition", path)
	}
	for _, name := range []string{"all", "any"} {
		raw, exists := obj[name]
		if !exists {
			continue
		}
		var children []json.RawMessage
		if len(obj) != 1 || json.Unmarshal(raw, &children) != nil || len(children) == 0 {
			return nil, fmt.Errorf("%s.%s must be a non-empty array and the only condition key", path, name)
		}
		result := &Condition{any: name == "any", branches: make([]*Condition, 0, len(children))}
		for i, child := range children {
			branch, err := compileCondition(child, fmt.Sprintf("%s.%s[%d]", path, name, i), depth+1, nodes, daily)
			if err != nil {
				return nil, err
			}
			result.branches = append(result.branches, branch)
		}
		return result, nil
	}
	var op string
	if err := json.Unmarshal(obj["op"], &op); err != nil || !slices.Contains([]string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"}, op) {
		return nil, fmt.Errorf("%s.op must be gt, gte, lt, lte, crosses_above or crosses_below", path)
	}
	left, err := compileOperand(obj["left"], path+".left", daily)
	if err != nil {
		return nil, err
	}
	right, err := compileOperand(obj["right"], path+".right", daily)
	if err != nil {
		return nil, err
	}
	if len(obj) != 3 {
		return nil, fmt.Errorf("%s comparison accepts only left, op and right", path)
	}
	return &Condition{op: op, left: left, right: right}, nil
}

func compileOperand(data json.RawMessage, path string, daily *bool) (operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || len(obj) != 1 {
		return operand{}, fmt.Errorf("%s must contain exactly one operand", path)
	}
	if raw, ok := obj["value"]; ok {
		value, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return operand{}, fmt.Errorf("%s.value must be a finite JSON number", path)
		}
		return operand{value: value}, nil
	}
	if raw, ok := obj["price"]; ok {
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil || fields == nil || len(fields) != 0 {
			return operand{}, fmt.Errorf("%s.price must be an empty object", path)
		}
		return operand{price: true}, nil
	}
	if raw, ok := obj["indicator"]; ok {
		var input struct {
			Name       string `json:"name"`
			Interval   string `json:"interval"`
			TimePeriod *int   `json:"time_period"`
		}
		if json.Unmarshal(raw, &input) != nil || strings.TrimSpace(input.Name) == "" {
			return operand{}, fmt.Errorf("%s.indicator requires a name and interval", path)
		}
		if input.Interval != "1day" && indicator.Duration(input.Interval) == 0 {
			return operand{}, fmt.Errorf("%s.indicator.interval %q is unsupported; use 1min, 5min, 1h or 1day", path, input.Interval)
		}
		if input.TimePeriod != nil && *input.TimePeriod <= 0 {
			return operand{}, fmt.Errorf("%s.indicator.time_period must be positive", path)
		}
		var options map[string]json.RawMessage
		if err := json.Unmarshal(raw, &options); err != nil {
			return operand{}, fmt.Errorf("%s.indicator must be an object: %w", path, err)
		}
		var field string
		if output, exists := options["field"]; exists {
			if err := json.Unmarshal(output, &field); err != nil {
				return operand{}, fmt.Errorf("%s.indicator.field must be a string", path)
			}
		}
		delete(options, "name")
		delete(options, "interval")
		delete(options, "field")
		for name, value := range options {
			if string(value) == "null" {
				delete(options, name)
			}
		}
		parameters, err := json.Marshal(options)
		if err != nil {
			return operand{}, err
		}
		spec := &Indicator{
			Name: strings.ToLower(strings.TrimSpace(input.Name)), Field: field, Options: string(parameters), Interval: input.Interval,
		}
		if input.Interval == "1day" {
			*daily = true
		} else {
			var err error
			spec.Config, spec.Field, err = indicator.Parse(spec.Name, spec.Field, spec.Options)
			if err != nil {
				return operand{}, fmt.Errorf("%s.indicator: %w", path, err)
			}
			spec.Key = spec.Config.Key()
		}
		return operand{indicator: spec}, nil
	}
	if raw, ok := obj["field"]; ok {
		var input string
		if err := json.Unmarshal(raw, &input); err != nil {
			return operand{}, fmt.Errorf("%s.field must be an endpoint and path string", path)
		}
		field, err := parseField(input)
		if err != nil {
			return operand{}, fmt.Errorf("%s.field: %w", path, err)
		}
		*daily = true
		return operand{field: field}, nil
	}
	return operand{}, fmt.Errorf("%s must use value, price, a daily indicator or a fundamental field", path)
}
