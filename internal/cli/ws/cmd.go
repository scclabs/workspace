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
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/scclabs/workspace/pkg/naming"
)

// ExitCodeError carries a subprocess exit status without printing duplicate CLI errors.
type ExitCodeError struct {
	Code int
}

func (e *ExitCodeError) Error() string {
	return fmt.Sprintf("command exited with status %d", e.Code)
}

// NewRootCmd builds the kubectl-ws CLI command tree.
func NewRootCmd(out, errOut io.Writer, loader func(*KubeFlags) (*Clients, error)) *cobra.Command {
	if out == nil {
		out = os.Stdout
	}
	if errOut == nil {
		errOut = os.Stderr
	}
	if loader == nil {
		loader = LoadClients
	}

	flags := &KubeFlags{}
	newSvc := func() (*Service, error) {
		clients, err := loader(flags)
		if err != nil {
			return nil, err
		}
		return &Service{
			Clients:    clients,
			AccountsNS: flags.EffectiveAccountsNamespace(),
			ManagersNS: flags.EffectiveManagersNamespace(),
			PlatformNS: flags.EffectivePlatformNamespace(),
			Out:        out,
			Err:        errOut,
		}, nil
	}

	root := &cobra.Command{
		Use:   "kubectl-ws",
		Short: "Manage scoped Workspace platform and tenant kubeconfig credentials",
		Long: "kubectl-ws manages two-tier Workspace identity credentials via Kubernetes ServiceAccounts and TokenRequest:\n" +
			"  - `platform` (Tier 0 / cluster-admin only): manage global platform/workspace manager accounts in workspace-managers.\n" +
			"  - `access`   (Tier 0 or Tier 1): manage per-Workspace tenant accounts in workspace-accounts.",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetOut(out)
	root.SetErr(errOut)

	pf := root.PersistentFlags()
	pf.StringVar(&flags.Kubeconfig, "kubeconfig", "", "Path to the kubeconfig file to use for CLI requests")
	pf.StringVar(&flags.Context, "context", "", "Name of the kubeconfig context to use (cluster server/CA are read from this context)")
	pf.StringVar(&flags.AccountsNamespace, "accounts-namespace", "", "Namespace holding Tier 2 tenant ServiceAccounts (env: WORKSPACE_ACCOUNTS_NAMESPACE)")
	pf.StringVar(&flags.ManagersNamespace, "managers-namespace", "", "Namespace holding Tier 1 platform manager ServiceAccounts (env: WORKSPACE_MANAGERS_NAMESPACE)")

	root.AddCommand(newPlatformCmd(newSvc))
	root.AddCommand(newAccessCmd(newSvc))
	return root
}

func newPlatformCmd(newSvc func() (*Service, error)) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "platform",
		Short: "Manage global platform / all-workspace manager accounts (cluster-admin only)",
		Long: "Manage Tier 1 ServiceAccounts in the managers identity namespace (cluster-admin only).\n" +
			"Accounts created here can manage all Workspaces and issue scoped kubeconfigs for per-Workspace users.",
	}

	var (
		name        string
		description string
		issue       bool
		duration    time.Duration
		output      string
		stdout      bool
	)

	createCmd := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a global platform/workspace manager account and optionally issue a kubeconfig",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.CreatePlatform(c.Context(), PlatformCreateOptions{
				Subject:     args[0],
				Name:        name,
				Description: description,
				Issue:       issue,
				Duration:    duration,
				Output:      output,
				Stdout:      stdout,
			})
		},
	}
	createCmd.Flags().StringVar(&name, "name", "", "Explicit ServiceAccount name override (DNS-1123 label)")
	createCmd.Flags().StringVar(&description, "description", "", "Optional description recorded on the ServiceAccount")
	createCmd.Flags().BoolVar(&issue, "issue", false, "Immediately issue a kubeconfig after creating the account")
	createCmd.Flags().DurationVar(&duration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	createCmd.Flags().StringVarP(&output, "output", "o", "", "Write kubeconfig to file (0600 permissions)")
	createCmd.Flags().BoolVar(&stdout, "stdout", false, "Write kubeconfig to stdout")

	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List all Tier 1 platform/workspace manager accounts",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.ListPlatforms(c.Context())
		},
	}

	var (
		kcName     string
		kcDuration time.Duration
		kcOutput   string
		kcStdout   bool
	)
	kubeconfigCmd := &cobra.Command{
		Use:   "kubeconfig <name>",
		Short: "Issue a fresh kubeconfig for an existing platform manager account",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.IssuePlatformKubeconfig(c.Context(), KubeconfigOptions{
				SubjectOrName: args[0],
				Name:          kcName,
				Duration:      kcDuration,
				Output:        kcOutput,
				Stdout:        kcStdout,
			})
		},
	}
	kubeconfigCmd.Flags().StringVar(&kcName, "name", "", "Explicit ServiceAccount name override")
	kubeconfigCmd.Flags().DurationVar(&kcDuration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	kubeconfigCmd.Flags().StringVarP(&kcOutput, "output", "o", "", "Write kubeconfig to file (0600 permissions)")
	kubeconfigCmd.Flags().BoolVar(&kcStdout, "stdout", false, "Write kubeconfig to stdout")

	var revokeName string
	revokeCmd := &cobra.Command{
		Use:   "revoke <name>",
		Short: "Immediately revoke all issued tokens by deleting and recreating the ServiceAccount (rotates UID)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.RevokePlatform(c.Context(), args[0], revokeName)
		},
	}
	revokeCmd.Flags().StringVar(&revokeName, "name", "", "Explicit ServiceAccount name override")

	var suspendName string
	suspendCmd := &cobra.Command{
		Use:   "suspend <name>",
		Short: "Temporarily remove RBAC bindings for a platform manager (does not revoke existing JWTs)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.SuspendPlatform(c.Context(), args[0], suspendName)
		},
	}
	suspendCmd.Flags().StringVar(&suspendName, "name", "", "Explicit ServiceAccount name override")

	var resumeName string
	resumeCmd := &cobra.Command{
		Use:   "resume <name>",
		Short: "Restore RBAC bindings for a suspended platform manager",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.ResumePlatform(c.Context(), args[0], resumeName)
		},
	}
	resumeCmd.Flags().StringVar(&resumeName, "name", "", "Explicit ServiceAccount name override")

	var deleteName string
	deleteCmd := &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a platform manager account and all of its RBAC bindings",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.DeletePlatform(c.Context(), args[0], deleteName)
		},
	}
	deleteCmd.Flags().StringVar(&deleteName, "name", "", "Explicit ServiceAccount name override")

	cmd.AddCommand(createCmd, listCmd, kubeconfigCmd, revokeCmd, suspendCmd, resumeCmd, deleteCmd)
	return cmd
}

func newAccessCmd(newSvc func() (*Service, error)) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "access",
		Short: "Manage per-Workspace tenant accounts and scoped kubeconfigs (cluster-admin or platform manager)",
		Long: "Manage Tier 2 ServiceAccounts in the accounts identity namespace.\n" +
			"Each account is bound strictly inside a single Workspace namespace with role runner, admin, or view.",
	}

	var (
		createWS       string
		createRole     string
		createName     string
		createDesc     string
		createIssue    bool
		createDuration time.Duration
		createOutput   string
		createStdout   bool
	)
	createCmd := &cobra.Command{
		Use:   "create <subject>",
		Short: "Create a per-Workspace tenant account and optionally issue a scoped kubeconfig",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.CreateAccess(c.Context(), AccessCreateOptions{
				Subject:     args[0],
				Name:        createName,
				Workspace:   createWS,
				Role:        createRole,
				Description: createDesc,
				Issue:       createIssue,
				Duration:    createDuration,
				Output:      createOutput,
				Stdout:      createStdout,
			})
		},
	}
	createCmd.Flags().StringVarP(&createWS, "workspace", "w", "", "Target Workspace name (required)")
	_ = createCmd.MarkFlagRequired("workspace")
	createCmd.Flags().StringVar(&createRole, "role", naming.AccessRoleRunner, "Tenant access role: runner | admin | view")
	createCmd.Flags().StringVar(&createName, "name", "", "Explicit ServiceAccount name override (DNS-1123 label)")
	createCmd.Flags().StringVar(&createDesc, "description", "", "Optional description recorded on the ServiceAccount")
	createCmd.Flags().BoolVar(&createIssue, "issue", false, "Immediately issue a scoped kubeconfig after creating the account")
	createCmd.Flags().DurationVar(&createDuration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	createCmd.Flags().StringVarP(&createOutput, "output", "o", "", "Write kubeconfig to file (0600 permissions)")
	createCmd.Flags().BoolVar(&createStdout, "stdout", false, "Write kubeconfig to stdout")

	var (
		listWS string
		listNS string
	)
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List Tier 2 tenant accounts (Workspace or NamespaceAccess)",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.ListAccessFiltered(c.Context(), listWS, listNS)
		},
	}
	listCmd.Flags().StringVarP(&listWS, "workspace", "w", "", "Filter by Workspace name")
	listCmd.Flags().StringVarP(&listNS, "namespace", "n", "", "Filter by NamespaceAccess target Namespace")

	var (
		kcWS       string
		kcNS       string
		kcName     string
		kcDuration time.Duration
		kcOutput   string
		kcStdout   bool
	)
	kubeconfigCmd := &cobra.Command{
		Use:   "kubeconfig <subject>",
		Short: "Issue a fresh scoped kubeconfig for a Tier 2 tenant account (-w <ws> or -n <ns>)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.IssueAccessKubeconfig(c.Context(), KubeconfigOptions{
				SubjectOrName: args[0],
				Name:          kcName,
				Workspace:     kcWS,
				Namespace:     kcNS,
				Duration:      kcDuration,
				Output:        kcOutput,
				Stdout:        kcStdout,
			})
		},
	}
	kubeconfigCmd.Flags().StringVarP(&kcWS, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	kubeconfigCmd.Flags().StringVarP(&kcNS, "namespace", "n", "", "Target NamespaceAccess Namespace (mutually exclusive with --workspace)")
	kubeconfigCmd.Flags().StringVar(&kcName, "name", "", "Explicit ServiceAccount name override")
	kubeconfigCmd.Flags().DurationVar(&kcDuration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	kubeconfigCmd.Flags().StringVarP(&kcOutput, "output", "o", "", "Write kubeconfig to file (0600 permissions)")
	kubeconfigCmd.Flags().BoolVar(&kcStdout, "stdout", false, "Write kubeconfig to stdout")

	var (
		setRoleWS   string
		setRoleName string
		setRoleVal  string
	)
	setRoleCmd := &cobra.Command{
		Use:   "set-role <subject>",
		Short: "Change a tenant account's role (recreates the RoleBinding because roleRef is immutable)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.SetAccessRole(c.Context(), setRoleWS, args[0], setRoleName, setRoleVal)
		},
	}
	setRoleCmd.Flags().StringVarP(&setRoleWS, "workspace", "w", "", "Target Workspace name (required)")
	_ = setRoleCmd.MarkFlagRequired("workspace")
	setRoleCmd.Flags().StringVar(&setRoleName, "name", "", "Explicit ServiceAccount name override")
	setRoleCmd.Flags().StringVar(&setRoleVal, "role", "", "New tenant access role: runner | admin | view (required)")
	_ = setRoleCmd.MarkFlagRequired("role")

	var (
		execWS       string
		execNS       string
		execName     string
		execDuration time.Duration
	)
	execCmd := &cobra.Command{
		Use:   "exec <subject> -- <command...>",
		Short: "Run a command with a short-lived ephemeral kubeconfig removed automatically on exit",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(c *cobra.Command, args []string) error {
			dashIdx := c.ArgsLenAtDash()
			if dashIdx < 1 || dashIdx >= len(args) {
				return errors.New("usage: kubectl ws access exec <subject> (-w <ws> | -n <ns>) -- <command...>")
			}
			svc, err := newSvc()
			if err != nil {
				return err
			}
			code, err := svc.ExecAccess(c.Context(), AccessExecOptions{
				SubjectOrName: args[0],
				Name:          execName,
				Workspace:     execWS,
				Namespace:     execNS,
				Duration:      execDuration,
				Command:       args[dashIdx:],
			})
			if err != nil {
				return err
			}
			if code != 0 {
				return &ExitCodeError{Code: code}
			}
			return nil
		},
	}
	execCmd.Flags().StringVarP(&execWS, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	execCmd.Flags().StringVarP(&execNS, "namespace", "n", "", "Target NamespaceAccess Namespace (mutually exclusive with --workspace)")
	execCmd.Flags().StringVar(&execName, "name", "", "Explicit ServiceAccount name override")
	execCmd.Flags().DurationVar(&execDuration, "duration", DefaultExecDuration, "Requested ephemeral token lifetime (>= 10m)")

	var (
		revokeWS   string
		revokeName string
	)
	revokeCmd := &cobra.Command{
		Use:   "revoke <subject>",
		Short: "Immediately revoke all issued tokens by rotating the tenant ServiceAccount UID",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.RevokeAccess(c.Context(), revokeWS, args[0], revokeName)
		},
	}
	revokeCmd.Flags().StringVarP(&revokeWS, "workspace", "w", "", "Target Workspace name (required)")
	_ = revokeCmd.MarkFlagRequired("workspace")
	revokeCmd.Flags().StringVar(&revokeName, "name", "", "Explicit ServiceAccount name override")

	var (
		suspendWS   string
		suspendName string
	)
	suspendCmd := &cobra.Command{
		Use:   "suspend <subject>",
		Short: "Temporarily remove the tenant RoleBinding (does not revoke existing JWTs)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.SuspendAccess(c.Context(), suspendWS, args[0], suspendName)
		},
	}
	suspendCmd.Flags().StringVarP(&suspendWS, "workspace", "w", "", "Target Workspace name (required)")
	_ = suspendCmd.MarkFlagRequired("workspace")
	suspendCmd.Flags().StringVar(&suspendName, "name", "", "Explicit ServiceAccount name override")

	var (
		resumeWS   string
		resumeName string
	)
	resumeCmd := &cobra.Command{
		Use:   "resume <subject>",
		Short: "Restore the tenant RoleBinding for a suspended account",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.ResumeAccess(c.Context(), resumeWS, args[0], resumeName)
		},
	}
	resumeCmd.Flags().StringVarP(&resumeWS, "workspace", "w", "", "Target Workspace name (required)")
	_ = resumeCmd.MarkFlagRequired("workspace")
	resumeCmd.Flags().StringVar(&resumeName, "name", "", "Explicit ServiceAccount name override")

	var (
		deleteWS   string
		deleteName string
	)
	deleteCmd := &cobra.Command{
		Use:   "delete <subject>",
		Short: "Delete the tenant RoleBinding and ServiceAccount",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.DeleteAccess(c.Context(), deleteWS, args[0], deleteName)
		},
	}
	deleteCmd.Flags().StringVarP(&deleteWS, "workspace", "w", "", "Target Workspace name (required)")
	_ = deleteCmd.MarkFlagRequired("workspace")
	deleteCmd.Flags().StringVar(&deleteName, "name", "", "Explicit ServiceAccount name override")

	var (
		adoptWS     string
		adoptDryRun bool
	)
	adoptCmd := &cobra.Command{
		Use:   "adopt-legacy",
		Short: "Add standard workspace labels to pre-existing tenant-<ws> ServiceAccounts and RoleBindings without rotating UID",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.AdoptLegacyAccess(c.Context(), adoptWS, adoptDryRun)
		},
	}
	adoptCmd.Flags().StringVarP(&adoptWS, "workspace", "w", "", "Limit adoption to one Workspace name")
	adoptCmd.Flags().BoolVar(&adoptDryRun, "dry-run", false, "Preview legacy accounts that would be adopted without modifying cluster objects")

	cmd.AddCommand(createCmd, listCmd, kubeconfigCmd, setRoleCmd, execCmd, revokeCmd, suspendCmd, resumeCmd, deleteCmd, adoptCmd)
	return cmd
}
