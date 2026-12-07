/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package ws

import (
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"strings"

	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"
)

// Build metadata overridable at link time via -ldflags.
var (
	Version   = "0.24.0"
	GitCommit = "dev"
	BuildDate = "dev"
)

const (
	outputFormatTable = "table"
	outputFormatText  = "text"
	outputFormatJSON  = "json"
	outputFormatYAML  = "yaml"
)

// VersionInfo describes the compiled kubectl-ws CLI build metadata.
type VersionInfo struct {
	Version   string `json:"version"`
	GitCommit string `json:"gitCommit"`
	BuildDate string `json:"buildDate"`
	GoVersion string `json:"goVersion"`
	Platform  string `json:"platform"`
}

// CurrentVersionInfo returns the active build metadata snapshot.
func CurrentVersionInfo() VersionInfo {
	return VersionInfo{
		Version:   Version,
		GitCommit: GitCommit,
		BuildDate: BuildDate,
		GoVersion: runtime.Version(),
		Platform:  fmt.Sprintf("%s/%s", runtime.GOOS, runtime.GOARCH),
	}
}

func newVersionCmd(out io.Writer) *cobra.Command {
	var (
		short  bool
		output string
	)
	cmd := &cobra.Command{
		Use:   "version",
		Short: "Print kubectl-ws version and build information",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			info := CurrentVersionInfo()
			format := strings.ToLower(strings.TrimSpace(output))
			if short && format == "" {
				_, err := fmt.Fprintln(out, info.Version)
				return err
			}
			switch format {
			case "", outputFormatText, outputFormatTable:
				_, err := fmt.Fprintf(
					out,
					"kubectl-ws %s\nGitCommit: %s\nBuildDate: %s\nGoVersion: %s\nPlatform:  %s\n",
					info.Version, info.GitCommit, info.BuildDate, info.GoVersion, info.Platform,
				)
				return err
			case outputFormatJSON, outputFormatYAML:
				return writeStructuredOutput(out, format, info)
			default:
				return fmt.Errorf("unsupported output format %q: expected text, json, or yaml", output)
			}
		},
	}
	cmd.Flags().BoolVar(&short, "short", false, "Print only the semantic version number")
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output format: text | json | yaml")
	return cmd
}

func newCompletionCmd(out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "completion [bash|zsh|fish|powershell]",
		Short: "Generate shell completion scripts for kubectl-ws",
		Long: "Generate shell completion scripts for kubectl-ws.\n\n" +
			"Examples:\n" +
			"  # Bash\n" +
			"  source <(kubectl ws completion bash)\n\n" +
			"  # Zsh\n" +
			"  source <(kubectl ws completion zsh)\n\n" +
			"  # Fish\n" +
			"  kubectl ws completion fish | source\n\n" +
			"  # PowerShell\n" +
			"  kubectl ws completion powershell | Out-String | Invoke-Expression",
		DisableFlagsInUseLine: true,
		ValidArgs:             []string{"bash", "zsh", "fish", "powershell"},
		Args:                  cobra.MatchAll(cobra.ExactArgs(1), cobra.OnlyValidArgs),
		RunE: func(c *cobra.Command, args []string) error {
			switch args[0] {
			case "bash":
				return c.Root().GenBashCompletionV2(out, true)
			case "zsh":
				return c.Root().GenZshCompletion(out)
			case "fish":
				return c.Root().GenFishCompletion(out, true)
			case "powershell":
				return c.Root().GenPowerShellCompletionWithDesc(out)
			default:
				return fmt.Errorf("unsupported shell %q", args[0])
			}
		},
	}
}

func writeStructuredOutput(out io.Writer, format string, payload any) error {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case outputFormatJSON:
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(payload)
	case outputFormatYAML:
		raw, err := yaml.Marshal(payload)
		if err != nil {
			return err
		}
		_, err = out.Write(raw)
		return err
	default:
		return fmt.Errorf("unsupported output format %q", format)
	}
}
