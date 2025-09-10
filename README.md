!temporal workflow start \
  --task-queue OA \
  --type AuditFlow \
  --workflow-id auditflow-001 \
  --input '{}'

!temporal workflow show --workflow-id  auditflow-001
