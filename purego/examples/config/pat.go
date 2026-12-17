//go:build zerobus_pat

package config

import "os"

// PATSettings is the connection configuration for an example that
// authenticates with a personal access token instead of OAuth.
type PATSettings struct {
	ServerEndpoint string
	WorkspaceURL   string
	TableName      string
	Token          string
}

// LoadPAT reads the connection variables for personal access token
// authentication, with the token in DATABRICKS_TOKEN. DATABRICKS_WORKSPACE_URL
// is optional because PAT streams do not use it.
func LoadPAT() PATSettings {
	return PATSettings{
		ServerEndpoint: RequireEnv("ZEROBUS_SERVER_ENDPOINT"),
		WorkspaceURL:   os.Getenv("DATABRICKS_WORKSPACE_URL"),
		TableName:      RequireEnv("ZEROBUS_TABLE_NAME"),
		Token:          RequireEnv("DATABRICKS_TOKEN"),
	}
}
