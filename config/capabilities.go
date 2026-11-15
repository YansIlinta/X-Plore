package config

import (
	"embed"
	"encoding/json"
)

//go:embed capabilities.json schema.json
var assets embed.FS

type CapabilityOption struct {
	State string `json:"state"`
	Notes string `json:"notes"`
}
type CapabilityField struct {
	Key     string                      `json:"key"`
	Options map[string]CapabilityOption `json:"options"`
}

var capabilityFields = readCapabilityFields()

func readCapabilityFields() []CapabilityField {
	data, err := assets.ReadFile("capabilities.json")
	if err != nil {
		panic(err)
	}
	var table struct {
		Fields []CapabilityField `json:"fields"`
	}
	if err = json.Unmarshal(data, &table); err != nil {
		panic(err)
	}
	return table.Fields
}

// CapabilitiesJSON 返回随程序发布的机器可读能力表。
func CapabilitiesJSON() []byte {
	data, _ := assets.ReadFile("capabilities.json")
	return data
}

// SchemaJSON 返回配置结构 schema；组合约束还须调用 Validate。
func SchemaJSON() []byte {
	data, _ := assets.ReadFile("schema.json")
	return data
}
