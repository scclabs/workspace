# AGENTS.md — workspace 开发红线

完整架构、CRD 字段、部署与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 硬性规则

- **禁止手工编辑生成物**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。
- **同步 CRD/RBAC**：修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后，必须运行 `make manifests generate`，并将 `config/crd/bases/` 同步到 `charts/workspace/templates/crd/`。
- **日志规范（`logcheck`）**：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。
- **禁止导入 `sort`**：`depguard` 禁止 `sort`，统一使用标准库 `slices`。

## 校验命令

```bash
make manifests generate fmt vet
make lint
make test          # 或离线运行 go test ./...
make helm-lint
```
