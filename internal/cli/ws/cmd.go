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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/scclabs/workspace/pkg/access"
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
	return newRootCmdWithNow(out, errOut, loader, nil)
}

func newRootCmdWithNow(out, errOut io.Writer, loader func(*KubeFlags) (*Clients, error), now func() time.Time) *cobra.Command {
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
			Now:        now,
		}, nil
	}

	root := &cobra.Command{
		Use:   "kubectl-ws",
		Short: "Operate Workspaces, cluster GPU capacity, diagnostics, and scoped tenant credentials",
		Long: "kubectl-ws manages Workspace operations and identity credentials:\n" +
			"  - `capacity`:   inspect ResourcePools, hardware families, and N+1 hot-spare invariant.\n" +
			"  - `status`:     view Workspace summary or detailed overview.\n" +
			"  - `suspend` / `resume`: pause or resume Workspaces (by name or -n <namespace>).\n" +
			"  - `doctor`:     run read-only cluster or Workspace/Namespace diagnostics.\n" +
			"  - `simulate`:   read-only What-If projection of a reserved-GPU change.\n" +
			"  - `dry-run`:    rehearse a manifest through admission (Server-Side DryRun).\n" +
			"  - `audit`:      export the multi-tenant compliance ledger (table/json/yaml/csv).\n" +
			"  - `platform` (Tier 0 / cluster-admin only): manage global platform/workspace manager accounts in workspace-managers.\n" +
			"  - `access`   (Tier 0 or Tier 1): manage per-Workspace or per-Namespace tenant ServiceAccount/OIDC access.",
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
	pf.StringVar(&flags.PlatformNamespace, "platform-namespace", "", "Operator platform namespace holding controller-manager and workspace-platform ConfigMap (env: WORKSPACE_NAMESPACE)")

	root.AddCommand(
		newVersionCmd(out),
		newCompletionCmd(out),
		newCapacityCmd(newSvc),
		newStatusCmd(newSvc),
		newSuspendCmd(newSvc),
		newResumeCmd(newSvc),
		newDoctorCmd(newSvc),
		newSimulateCmd(newSvc),
		newDryRunCmd(newSvc),
		newAuditCmd(newSvc),
		newPlatformCmd(newSvc),
		newAccessCmd(newSvc),
	)
	return root
}

func newCapacityCmd(newSvc func() (*Service, error)) *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "capacity",
		Short: "Display physical ResourcePool and root-cohort hardware family GPU capacity",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.Capacity(c.Context(), CapacityOptions{Output: output})
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output format: table | json | yaml")
	return cmd
}

func newStatusCmd(newSvc func() (*Service, error)) *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "status [workspace]",
		Short: "Show summary of all Workspaces or detailed status of one Workspace",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			wsName := ""
			if len(args) == 1 {
				wsName = args[0]
			}
			return svc.Status(c.Context(), StatusOptions{
				Workspace: wsName,
				Output:    output,
			})
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output format: table | json | yaml")
	return cmd
}

func newSuspendCmd(newSvc func() (*Service, error)) *cobra.Command {
	var (
		namespace string
		drain     bool
	)
	cmd := &cobra.Command{
		Use:   "suspend [workspace]",
		Short: "Suspend a Workspace (by name or -n <namespace>)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			wsName := ""
			if len(args) == 1 {
				wsName = args[0]
			}
			return svc.Suspend(c.Context(), SuspendOptions{
				Workspace: wsName,
				Namespace: namespace,
				Drain:     drain,
			})
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "Target Workspace-managed Namespace instead of a Workspace name")
	cmd.Flags().BoolVar(&drain, "drain", false, "Set suspendPolicy=HoldAndDrain to evict running Kueue workloads")
	return cmd
}

func newResumeCmd(newSvc func() (*Service, error)) *cobra.Command {
	var namespace string
	cmd := &cobra.Command{
		Use:   "resume [workspace]",
		Short: "Resume a suspended Workspace (by name or -n <namespace>)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			wsName := ""
			if len(args) == 1 {
				wsName = args[0]
			}
			return svc.Resume(c.Context(), ResumeOptions{
				Workspace: wsName,
				Namespace: namespace,
			})
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "Target Workspace-managed Namespace instead of a Workspace name")
	return cmd
}

func newDoctorCmd(newSvc func() (*Service, error)) *cobra.Command {
	var (
		namespace string
		output    string
	)
	cmd := &cobra.Command{
		Use:   "doctor [workspace]",
		Short: "Run read-only diagnostics on the cluster, a Workspace, or a Namespace (-n <ns>)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			wsName := ""
			if len(args) == 1 {
				wsName = args[0]
			}
			return svc.Doctor(c.Context(), DoctorOptions{
				Workspace: wsName,
				Namespace: namespace,
				Output:    output,
			})
		},
	}
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "Inspect a specific Namespace instead of the whole cluster or a Workspace")
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output format: text | json | yaml")
	return cmd
}

func newSimulateCmd(newSvc func() (*Service, error)) *cobra.Command {
	var (
		workspace  string
		gpuModel   string
		rdma       bool
		guaranteed int32
		jsonOut    bool
		output     string
	)
	cmd := &cobra.Command{
		Use:   "simulate --workspace <name> --gpu-model <model> [--rdma] [--guaranteed <n>]",
		Short: "Read-only What-If projection of the cohort capacity impact of a guaranteed-GPU change",
		Long: "Snapshot ResourcePools and Workspaces, then project SchedulableGPUs, ReservedGPUs,\n" +
			"HotSpareGPUs, SellableGuaranteeGPUs, and CohortPhase before and after the change.\n" +
			"Zero cluster writes are performed.",
		Args: cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			format := output
			if strings.TrimSpace(format) == "" && jsonOut {
				format = outputFormatJSON
			}
			return svc.Simulate(c.Context(), SimulateOptions{
				Workspace:     workspace,
				GPUModel:      gpuModel,
				RDMA:          rdma,
				RDMASet:       c.Flags().Changed("rdma"),
				Guaranteed:    guaranteed,
				GuaranteedSet: c.Flags().Changed("guaranteed"),
				Output:        format,
			})
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "", "Workspace whose guaranteed GPU quota should be simulated (required)")
	cmd.Flags().StringVar(&gpuModel, "gpu-model", "", "GPU family to simulate (inferred from the existing guarantee or ResourcePool when omitted)")
	cmd.Flags().BoolVar(&rdma, "rdma", false, "Simulate the RDMA-capable variant of the GPU family")
	cmd.Flags().Int32Var(&guaranteed, "guaranteed", 0, "Guaranteed GPUs to simulate (defaults to the current guarantee)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Emit the simulation report as JSON")
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output format: table | json | yaml (overrides --json)")
	return cmd
}

func newDryRunCmd(newSvc func() (*Service, error)) *cobra.Command {
	var (
		file      string
		namespace string
		output    string
	)
	cmd := &cobra.Command{
		Use:   "dry-run -f <manifest.yaml> [-n <namespace>]",
		Short: "Rehearse a (multi-document) manifest through admission with Server-Side DryRun",
		Long: "Submit each document with DryRun=All so mutating webhooks and ValidatingAdmissionPolicies\n" +
			"run exactly as in production while nothing is persisted. Prints the injected field diff\n" +
			"queue-name, InstanceType resources, runtimeClassName, max-exec-time-seconds, and rdma,\n" +
			"or the VAP/Webhook rejection with remediation hints.",
		Args: cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.DryRun(c.Context(), DryRunOptions{File: file, Namespace: namespace, Output: output})
		},
	}
	cmd.Flags().StringVarP(&file, "filename", "f", "", "Manifest file containing one or more YAML documents (use - for stdin)")
	cmd.Flags().StringVarP(&namespace, "namespace", "n", "", "Default namespace for documents that omit metadata.namespace")
	cmd.Flags().StringVarP(&output, "output", "o", "", "Output format: table | json | yaml")
	return cmd
}

func newAuditCmd(newSvc func() (*Service, error)) *cobra.Command {
	var format string
	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Export the cluster-wide compliance ledger for Workspaces",
		Long: "Report isolation, Pod Security Admission level, reserved/Spot quota, expiry,\n" +
			"native Tier 2 access subjects and TTLs, and abnormal conditions.",
		Args: cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.Audit(c.Context(), AuditOptions{Format: format})
		},
	}
	cmd.Flags().StringVar(&format, "format", "", "Output format: table | json | yaml | csv")
	return cmd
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
		insecureTLS bool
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
				Subject:               args[0],
				Name:                  name,
				Description:           description,
				Issue:                 issue,
				Duration:              duration,
				Output:                output,
				Stdout:                stdout,
				InsecureSkipTLSVerify: insecureTLS,
			})
		},
	}
	createCmd.Flags().StringVar(&name, "name", "", "Explicit ServiceAccount name override (DNS-1123 label)")
	createCmd.Flags().StringVar(&description, "description", "", "Optional description recorded on the ServiceAccount")
	createCmd.Flags().BoolVar(&issue, "issue", false, "Immediately issue a kubeconfig after creating the account")
	createCmd.Flags().DurationVar(&duration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	createCmd.Flags().StringVarP(&output, "output", "o", "", "Write kubeconfig to file (0600 permissions); required unless --stdout is given")
	createCmd.Flags().BoolVar(&stdout, "stdout", false, "Print kubeconfig to stdout (the bearer token reaches terminal scrollback, shell history and CI logs)")
	createCmd.Flags().BoolVar(&insecureTLS, "insecure-skip-tls-verify", false, "Issue a kubeconfig that does not verify the API server certificate (only needed when the source kubeconfig disables verification)")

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
		kcInsecure bool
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
				SubjectOrName:         args[0],
				Name:                  kcName,
				Duration:              kcDuration,
				Output:                kcOutput,
				Stdout:                kcStdout,
				InsecureSkipTLSVerify: kcInsecure,
			})
		},
	}
	kubeconfigCmd.Flags().StringVar(&kcName, "name", "", "Explicit ServiceAccount name override")
	kubeconfigCmd.Flags().DurationVar(&kcDuration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	kubeconfigCmd.Flags().StringVarP(&kcOutput, "output", "o", "", "Write kubeconfig to file (0600 permissions); required unless --stdout is given")
	kubeconfigCmd.Flags().BoolVar(&kcStdout, "stdout", false, "Print kubeconfig to stdout (the bearer token reaches terminal scrollback, shell history and CI logs)")
	kubeconfigCmd.Flags().BoolVar(&kcInsecure, "insecure-skip-tls-verify", false, "Issue a kubeconfig that does not verify the API server certificate (only needed when the source kubeconfig disables verification)")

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
		Short: "Suspend a platform manager: drop its RBAC bindings and rotate the ServiceAccount UID (invalidates issued tokens)",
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
		Short: "Restore RBAC bindings for a suspended platform manager (tokens revoked at suspend time stay invalid)",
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

func validateAccessTargetFlags(ws, ns string) (string, string, error) {
	ws = strings.TrimSpace(ws)
	ns = strings.TrimSpace(ns)
	if ws != "" && ns != "" {
		return "", "", errors.New("specify either --workspace or --namespace, not both")
	}
	if ws == "" && ns == "" {
		return "", "", errors.New("either --workspace or --namespace is required")
	}
	return ws, ns, nil
}

func newAccessSubjectActionCmd(
	newSvc func() (*Service, error),
	use, short string,
	actionFn func(svc *Service, ctx context.Context, ws, ns, kind, subject, saName string) error,
) *cobra.Command {
	var wsName, nsName, kind, saName string
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			ws, ns, err := validateAccessTargetFlags(wsName, nsName)
			if err != nil {
				return err
			}
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return actionFn(svc, c.Context(), ws, ns, kind, args[0], saName)
		},
	}
	cmd.Flags().StringVarP(&wsName, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	cmd.Flags().StringVarP(&nsName, "namespace", "n", "", "Target Namespace (mutually exclusive with --workspace)")
	cmd.Flags().StringVar(&kind, "kind", access.KindServiceAccount, "Subject kind: ServiceAccount | User | Group")
	cmd.Flags().StringVar(&saName, "name", "", "Explicit ServiceAccount name override (ServiceAccount only)")
	return cmd
}

func newAccessCmd(newSvc func() (*Service, error)) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "access",
		Short: "Manage per-Workspace and per-Namespace tenant accounts, OIDC bindings, and kubeconfigs",
		Long: "Manage Tier 2 tenant access credentials using native ServiceAccounts, RoleBindings, and TokenRequests:\n" +
			"  - `-w <workspace>`: target the Workspace's managed Namespace.\n" +
			"  - `-n <namespace>`: target any Workspace-managed or access-enabled Namespace.",
	}

	var (
		createWS        string
		createNS        string
		createKind      string
		createRole      string
		createName      string
		createDesc      string
		createExpiresAt string
		createTTL       time.Duration
		createIssue     bool
		createDuration  time.Duration
		createOutput    string
		createStdout    bool
		createInsecure  bool
	)
	createCmd := &cobra.Command{
		Use:   "create <subject>",
		Short: "Create or update a tenant access grant (ServiceAccount, OIDC User, or Group)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.CreateAccess(c.Context(), AccessCreateOptions{
				Subject:               args[0],
				Name:                  createName,
				Workspace:             createWS,
				Namespace:             createNS,
				Kind:                  createKind,
				Role:                  createRole,
				Description:           createDesc,
				ExpiresAt:             createExpiresAt,
				TTL:                   createTTL,
				Issue:                 createIssue,
				Duration:              createDuration,
				Output:                createOutput,
				Stdout:                createStdout,
				InsecureSkipTLSVerify: createInsecure,
			})
		},
	}
	createCmd.Flags().StringVarP(&createWS, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	createCmd.Flags().StringVarP(&createNS, "namespace", "n", "", "Target Namespace (mutually exclusive with --workspace)")
	createCmd.Flags().StringVar(&createKind, "kind", access.KindServiceAccount, "Subject kind: ServiceAccount | User | Group")
	createCmd.Flags().StringVar(&createRole, "role", naming.AccessRoleRunner, "Tenant access role: runner | edit | admin | view")
	createCmd.Flags().StringVar(&createName, "name", "", "Explicit ServiceAccount name override (DNS-1123 label; ServiceAccount only)")
	createCmd.Flags().StringVar(&createDesc, "description", "", "Optional description recorded on the ServiceAccount")
	createCmd.Flags().StringVar(&createExpiresAt, "expires-at", "", "Optional RFC3339 expiration timestamp (mutually exclusive with --ttl)")
	createCmd.Flags().DurationVar(&createTTL, "ttl", 0, "Optional relative expiration duration from now (mutually exclusive with --expires-at)")
	createCmd.Flags().BoolVar(&createIssue, "issue", false, "Immediately issue a scoped kubeconfig after creating the ServiceAccount")
	createCmd.Flags().DurationVar(&createDuration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	createCmd.Flags().StringVarP(&createOutput, "output", "o", "", "Write kubeconfig to file (0600 permissions); required unless --stdout is given")
	createCmd.Flags().BoolVar(&createStdout, "stdout", false, "Print kubeconfig to stdout (the bearer token reaches terminal scrollback, shell history and CI logs)")
	createCmd.Flags().BoolVar(&createInsecure, "insecure-skip-tls-verify", false, "Issue a kubeconfig that does not verify the API server certificate (only needed when the source kubeconfig disables verification)")

	var (
		listWS string
		listNS string
	)
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List Tier 2 tenant accounts and OIDC RoleBindings",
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
	listCmd.Flags().StringVarP(&listNS, "namespace", "n", "", "Filter by target Namespace")

	var (
		kcWS       string
		kcNS       string
		kcName     string
		kcDuration time.Duration
		kcOutput   string
		kcStdout   bool
		kcInsecure bool
	)
	kubeconfigCmd := &cobra.Command{
		Use:   "kubeconfig <subject>",
		Short: "Issue a fresh scoped kubeconfig for a Tier 2 tenant ServiceAccount (-w <ws> or -n <ns>)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.IssueAccessKubeconfig(c.Context(), KubeconfigOptions{
				SubjectOrName:         args[0],
				Name:                  kcName,
				Workspace:             kcWS,
				Namespace:             kcNS,
				Duration:              kcDuration,
				Output:                kcOutput,
				Stdout:                kcStdout,
				InsecureSkipTLSVerify: kcInsecure,
			})
		},
	}
	kubeconfigCmd.Flags().StringVarP(&kcWS, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	kubeconfigCmd.Flags().StringVarP(&kcNS, "namespace", "n", "", "Target Namespace (mutually exclusive with --workspace)")
	kubeconfigCmd.Flags().StringVar(&kcName, "name", "", "Explicit ServiceAccount name override")
	kubeconfigCmd.Flags().DurationVar(&kcDuration, "duration", DefaultTokenDuration, "Requested token lifetime (>= 10m; server cap still applies)")
	kubeconfigCmd.Flags().StringVarP(&kcOutput, "output", "o", "", "Write kubeconfig to file (0600 permissions); required unless --stdout is given")
	kubeconfigCmd.Flags().BoolVar(&kcStdout, "stdout", false, "Print kubeconfig to stdout (the bearer token reaches terminal scrollback, shell history and CI logs)")
	kubeconfigCmd.Flags().BoolVar(&kcInsecure, "insecure-skip-tls-verify", false, "Issue a kubeconfig that does not verify the API server certificate (only needed when the source kubeconfig disables verification)")

	var (
		setRoleWS   string
		setRoleNS   string
		setRoleKind string
		setRoleName string
		setRoleVal  string
	)
	setRoleCmd := &cobra.Command{
		Use:   "set-role <subject>",
		Short: "Change a tenant subject's role (-w <ws> or -n <ns>)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			ws, ns, err := validateAccessTargetFlags(setRoleWS, setRoleNS)
			if err != nil {
				return err
			}
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.SetAccessRole(c.Context(), ws, ns, setRoleKind, args[0], setRoleName, setRoleVal)
		},
	}
	setRoleCmd.Flags().StringVarP(&setRoleWS, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	setRoleCmd.Flags().StringVarP(&setRoleNS, "namespace", "n", "", "Target Namespace (mutually exclusive with --workspace)")
	setRoleCmd.Flags().StringVar(&setRoleKind, "kind", access.KindServiceAccount, "Subject kind: ServiceAccount | User | Group")
	setRoleCmd.Flags().StringVar(&setRoleName, "name", "", "Explicit ServiceAccount name override (ServiceAccount only)")
	setRoleCmd.Flags().StringVar(&setRoleVal, "role", "", "New tenant access role: runner | edit | admin | view (required)")
	_ = setRoleCmd.MarkFlagRequired("role")

	var (
		execWS       string
		execNS       string
		execName     string
		execDuration time.Duration
		execInsecure bool
	)
	execCmd := &cobra.Command{
		Use:   "exec <subject> -- <command...>",
		Short: "Run a command with a short-lived ephemeral kubeconfig removed automatically on exit",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(c *cobra.Command, args []string) error {
			dashIdx := c.ArgsLenAtDash()
			if dashIdx != 1 || dashIdx >= len(args) {
				return errors.New("usage: kubectl ws access exec <subject> (-w <ws> | -n <ns>) -- <command...>")
			}
			svc, err := newSvc()
			if err != nil {
				return err
			}
			code, err := svc.ExecAccess(c.Context(), AccessExecOptions{
				SubjectOrName:         args[0],
				Name:                  execName,
				Workspace:             execWS,
				Namespace:             execNS,
				Duration:              execDuration,
				Command:               args[dashIdx:],
				InsecureSkipTLSVerify: execInsecure,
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
	execCmd.Flags().StringVarP(&execNS, "namespace", "n", "", "Target Namespace (mutually exclusive with --workspace)")
	execCmd.Flags().StringVar(&execName, "name", "", "Explicit ServiceAccount name override")
	execCmd.Flags().DurationVar(&execDuration, "duration", DefaultExecDuration, "Requested ephemeral token lifetime (10m..4h)")
	execCmd.Flags().BoolVar(&execInsecure, "insecure-skip-tls-verify", false, "Run against the cluster without verifying its API server certificate (only needed when the source kubeconfig disables verification)")

	var (
		revokeWS   string
		revokeNS   string
		revokeName string
	)
	revokeCmd := &cobra.Command{
		Use:   "revoke <subject>",
		Short: "Revoke all issued tokens by rotating the ServiceAccount UID (-w <ws> or -n <ns>)",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			ws, ns, err := validateAccessTargetFlags(revokeWS, revokeNS)
			if err != nil {
				return err
			}
			svc, err := newSvc()
			if err != nil {
				return err
			}
			return svc.RevokeAccess(c.Context(), ws, ns, args[0], revokeName)
		},
	}
	revokeCmd.Flags().StringVarP(&revokeWS, "workspace", "w", "", "Target Workspace name (mutually exclusive with --namespace)")
	revokeCmd.Flags().StringVarP(&revokeNS, "namespace", "n", "", "Target Namespace (mutually exclusive with --workspace)")
	revokeCmd.Flags().StringVar(&revokeName, "name", "", "Explicit ServiceAccount name override")

	suspendCmd := newAccessSubjectActionCmd(
		newSvc,
		"suspend <subject>",
		"Suspend a tenant ServiceAccount: drop its RoleBinding and rotate its UID to invalidate issued tokens (-w <ws> or -n <ns>)",
		func(svc *Service, ctx context.Context, ws, ns, kind, subject, saName string) error {
			return svc.SuspendAccess(ctx, ws, ns, kind, subject, saName)
		},
	)
	resumeCmd := newAccessSubjectActionCmd(
		newSvc,
		"resume <subject>",
		"Resume a suspended tenant ServiceAccount by restoring its RoleBinding; tokens revoked at suspend time stay invalid (-w <ws> or -n <ns>)",
		func(svc *Service, ctx context.Context, ws, ns, kind, subject, saName string) error {
			return svc.ResumeAccess(ctx, ws, ns, kind, subject, saName)
		},
	)
	deleteCmd := newAccessSubjectActionCmd(
		newSvc,
		"delete <subject>",
		"Delete a tenant access grant (-w <ws> or -n <ns>)",
		func(svc *Service, ctx context.Context, ws, ns, kind, subject, saName string) error {
			return svc.DeleteAccess(ctx, ws, ns, kind, subject, saName)
		},
	)

	cmd.AddCommand(createCmd, listCmd, kubeconfigCmd, setRoleCmd, execCmd, revokeCmd, suspendCmd, resumeCmd, deleteCmd)
	return cmd
}
