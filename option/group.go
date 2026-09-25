package option

import "github.com/sagernet/sing/common/json/badoption"

type SelectorOutboundOptions struct {
	GroupCommonOption
	Default                   OutboundReference `json:"default,omitzero"`
	InterruptExistConnections bool              `json:"interrupt_exist_connections,omitempty"`
}

type URLTestOutboundOptions struct {
	GroupCommonOption
	URL                       string                 `json:"url,omitempty"`
	Interval                  badoption.Duration     `json:"interval,omitempty"`
	Tolerance                 uint16                 `json:"tolerance,omitempty"`
	IdleTimeout               badoption.Duration     `json:"idle_timeout,omitempty"`
	InterruptExistConnections bool                   `json:"interrupt_exist_connections,omitempty"`
	Fallback                  URLTestFallbackOptions `json:"fallback,omitempty"`
}

type GroupCommonOption struct {
	Outbounds       []OutboundReference `json:"outbounds,omitempty"`
	Providers       []string            `json:"providers,omitempty" reference:"provider"`
	Exclude         *badoption.Regexp   `json:"exclude,omitempty"`
	Include         *badoption.Regexp   `json:"include,omitempty"`
	UseAllProviders bool                `json:"use_all_providers,omitempty"`
}

type URLTestFallbackOptions struct {
	Enabled  bool               `json:"enabled,omitempty"`
	MaxDelay badoption.Duration `json:"max_delay,omitempty"`
}

type LoadBalanceOutboundOptions struct {
	GroupCommonOption
	URL                       string                    `json:"url,omitempty"`
	Interval                  badoption.Duration        `json:"interval,omitempty"`
	IdleTimeout               badoption.Duration        `json:"idle_timeout,omitempty"`
	TTL                       badoption.Duration        `json:"ttl,omitempty"`
	Strategy                  string                    `json:"strategy,omitempty"`
	ExcludeThreshold          int                       `json:"exclude_threshold,omitempty"`
	InterruptExistConnections bool                      `json:"interrupt_exist_connections,omitempty"`
	InterruptExclude          []InterruptExcludeOptions `json:"interrupt_exclude,omitempty"`
}

type InterruptExcludeOptions struct {
	DomainSuffix badoption.Listable[string] `json:"domain_suffix,omitempty"`
	PackageName  badoption.Listable[string] `json:"package_name,omitempty"`
	ProcessName  badoption.Listable[string] `json:"process_name,omitempty"`
	ProcessPath  badoption.Listable[string] `json:"process_path,omitempty"`
	Port         badoption.Listable[uint16] `json:"port,omitempty"`
	RuleSet      badoption.Listable[string] `json:"rule_set,omitempty" reference:"rule_set"`
}
