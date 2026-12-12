package indicator

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

const MaxHistory = 2048

type Config struct {
	Name      string
	Series    string
	Period    int
	Fast      int
	Slow      int
	Signal    int
	Deviation float64
}

func Duration(interval string) time.Duration {
	switch interval {
	case "1min":
		return time.Minute
	case "5min":
		return 5 * time.Minute
	case "1h":
		return time.Hour
	default:
		return 0
	}
}

func Parse(name, field, options string) (Config, string, error) {
	var params struct {
		Period    *int     `json:"time_period"`
		Fast      *int     `json:"fast_period"`
		Slow      *int     `json:"slow_period"`
		Signal    *int     `json:"signal_period"`
		Deviation *float64 `json:"sd"`
		MA        string   `json:"ma_type"`
		Series    string   `json:"series_type"`
	}
	decoder := json.NewDecoder(strings.NewReader(options))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&params); err != nil {
		return Config{}, "", err
	}
	config := Config{Name: name, Series: params.Series}
	if config.Series == "" {
		config.Series = "close"
	}
	switch config.Series {
	case "open", "high", "low", "close":
	default:
		return Config{}, "", errors.New("series_type must be open, high, low or close")
	}
	switch name {
	case "sma", "ema", "roc":
		config.Period = 9
	case "rsi":
		config.Period = 14
	case "bbands":
		config.Period, config.Deviation = 20, 2
	case "macd":
		config.Fast, config.Slow, config.Signal = 12, 26, 9
	default:
		return Config{}, "", fmt.Errorf("unsupported stream indicator %q; use sma, ema, rsi, macd, bbands or roc", name)
	}

	if params.Period != nil {
		if name == "macd" {
			return Config{}, "", errors.New("macd uses fast_period, slow_period and signal_period")
		}
		config.Period = *params.Period
	}
	if name == "macd" {
		if params.Fast != nil {
			config.Fast = *params.Fast
		}
		if params.Slow != nil {
			config.Slow = *params.Slow
		}
		if params.Signal != nil {
			config.Signal = *params.Signal
		}
		if config.Fast < 1 || config.Fast >= config.Slow || config.Slow > 256 || config.Signal < 1 || config.Signal > 256 {
			return Config{}, "", errors.New("macd requires 1 <= fast_period < slow_period <= 256 and signal_period between 1 and 256")
		}
	} else {
		if params.Fast != nil || params.Slow != nil || params.Signal != nil {
			return Config{}, "", errors.New("fast_period, slow_period and signal_period apply only to macd")
		}
		if config.Period < 1 || config.Period > 256 {
			return Config{}, "", errors.New("stream time_period must be between 1 and 256")
		}
	}
	if name == "bbands" {
		if params.Deviation != nil {
			config.Deviation = *params.Deviation
		}
		if config.Deviation <= 0 || math.IsInf(config.Deviation, 0) || math.IsNaN(config.Deviation) {
			return Config{}, "", errors.New("bbands sd must be a positive finite number")
		}
		if params.MA != "" && !strings.EqualFold(params.MA, "SMA") {
			return Config{}, "", errors.New("stream bbands supports ma_type SMA")
		}
	} else if params.Deviation != nil || params.MA != "" {
		return Config{}, "", errors.New("sd and ma_type apply only to bbands")
	}

	if field == "" {
		field = name
		if name == "bbands" {
			field = "middle_band"
		}
	}
	switch name {
	case "macd":
		if field != "macd" && field != "macd_signal" && field != "macd_hist" {
			return Config{}, "", errors.New("macd field must be macd, macd_signal or macd_hist")
		}
	case "bbands":
		if field != "upper_band" && field != "middle_band" && field != "lower_band" {
			return Config{}, "", errors.New("bbands field must be upper_band, middle_band or lower_band")
		}
	default:
		if field != name {
			return Config{}, "", fmt.Errorf("%s field must be %s", name, name)
		}
	}
	return config, field, nil
}

func (c Config) Key() string {
	return fmt.Sprintf("%s/%s/%d/%d/%d/%d/%g", c.Name, c.Series, c.Period, c.Fast, c.Slow, c.Signal, c.Deviation)
}

func (c Config) WarmBars() int {
	switch c.Name {
	case "ema", "rsi":
		return min(MaxHistory, max(64, 8*c.Period+1))
	case "macd":
		return min(MaxHistory, max(96, 8*c.Slow+8*c.Signal))
	default:
		return c.Period + 1
	}
}
