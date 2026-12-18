<#
.SYNOPSIS
PowerShell runner for standalone skill repository api-transactional-outbox-saga.
#>
[CmdletBinding()]
param(
    [ValidateSet('Info', 'Checklist', 'Template', 'Validate', 'InstallLocal', 'Playbook')]
    [string]$Mode = 'Info',
    [string]$Path = '',
    [string]$TargetDir = '.agents/skills/api-transactional-outbox-saga'
)

$ErrorActionPreference = 'Stop'
$SkillId = '035'
$SkillSlug = 'api-transactional-outbox-saga'
$RepoUrl = 'https://github.com/vbc-official/api-transactional-outbox-saga.git'

$RequiredInputs = @(
    @{ Field = 'Domain Transaction'; Detail = 'The primary DB write and the exact domain events that must be emitted atomically.' },
    @{ Field = 'Event Broker'; Detail = 'Target message bus (Kafka, RabbitMQ, SQS/SNS, NATS) and partitioning key (for example, aggregate_id).' },
    @{ Field = 'Relay Mechanism'; Detail = 'Polling publisher (SELECT FOR UPDATE SKIP LOCKED) or CDC log tailing (Debezium).' },
    @{ Field = 'Saga Steps'; Detail = 'Ordered workflow steps, forward actions, timeouts, and compensating actions on failure.' }
)
$Checklist = @(
    'outbox_events table migration with partial index on unpublished rows.',
    'Transactional helper writing domain + outbox records together.',
    'Outbox relay (or Debezium config) with trace context propagation and pruning.',
    'Consumer inbox deduplication and saga compensation tests passing.'
)

$WorkflowSteps = @(
    @{ Step = 'Create the Outbox Table and Index'; Actions = @('Add an outbox_events table: id (UUID/ULID), aggregate_type, aggregate_id, event_type, payload (JSONB), trace_context, created_at, published_at.', 'Index (published_at) WHERE published_at IS NULL (partial index) for fast polling.') },
    @{ Step = 'Write Domain State and Outbox Atomically'; Actions = @('Insert the outbox_events row inside the exact same DB transaction as the domain INSERT/UPDATE.', 'Propagate the current OpenTelemetry traceparent into the outbox record so async consumers link back to the originating trace.') },
    @{ Step = 'Implement Outbox Relay (Polling or CDC)'; Actions = @('For polling relays, fetch batches using SELECT ... FOR UPDATE SKIP LOCKED, publish to the broker keyed by aggregate_id, then mark published_at = NOW().', 'For CDC (Debezium), stream WAL changes directly from outbox_events and configure retention/partitioning to prune old rows.') },
    @{ Step = 'Design Saga Orchestrator and Compensations'; Actions = @('Model saga state explicitly (STARTED, STEP_1_DONE, COMPENSATING, FAILED, COMPLETED) in persistent storage.', 'Execute compensating steps in reverse order on failure, ensuring every forward and compensating step is idempotent.') },
    @{ Step = 'Test Crash Recovery and Deduplication'; Actions = @('Simulate a crash after broker publish but before published_at update to verify consumer deduplication handles the duplicate.', 'Test saga failure at step 2 of 3 and verify step 1''s compensation executes cleanly.') }
)
$Rules = @(
    'Dual-write prohibition: NEVER call broker.publish() inside or immediately after a DB transaction without an outbox.',
    'Preserve per-aggregate ordering by using aggregate_id as the broker partition/message-group key.',
    'Every consumer of outbox events must track processed event_id values (inbox table) to guarantee effectively-once processing.'
)

switch ($Mode) {
    'Info' {
        [PSCustomObject]@{
            Id = $SkillId
            Slug = $SkillSlug
            Title = 'Transactional Outbox Pattern and Distributed Saga Orchestration'
            Category = 'Backend & API Architecture'
            RequiredInputs = $RequiredInputs.Count
            ChecklistItems = $Checklist.Count
            CloneCommand = "git clone $RepoUrl $TargetDir"
        } | Format-List
    }
    'Checklist' {
        for ($i = 0; $i -lt $Checklist.Count; $i++) {
            Write-Output ("{0}. [ ] {1}" -f ($i + 1), $Checklist[$i])
        }
    }
    'Playbook' {
        Write-Output "Playbook for $SkillSlug ($SkillId)"
        for ($i = 0; $i -lt $WorkflowSteps.Count; $i++) {
            Write-Output ("{0}. {1}" -f ($i + 1), $WorkflowSteps[$i].Step)
            foreach ($act in $WorkflowSteps[$i].Actions) { Write-Output "   - $act" }
        }
        Write-Output "Rules:"
        foreach ($r in $Rules) { Write-Output "  * $r" }
    }
    'Template' {
        $outPath = if ($Path) { $Path } else { "$SkillSlug-input.json" }
        $tpl = [ordered]@{}
        foreach ($item in $RequiredInputs) { $tpl[$item.Field] = '' }
        $tpl | ConvertTo-Json -Depth 4 | Set-Content -Path $outPath -Encoding UTF8
        Write-Output "Created template at $outPath"
    }
    'Validate' {
        if (-not $Path -or -not (Test-Path $Path)) { throw "Provide an existing JSON file via -Path." }
        $payload = Get-Content -Path $Path -Raw -Encoding UTF8 | ConvertFrom-Json
        $missing = @()
        $present = @()
        foreach ($item in $RequiredInputs) {
            $f = $item.Field
            $val = $payload.$f
            if ($null -eq $val -or [string]::IsNullOrWhiteSpace([string]$val)) { $missing += $f } else { $present += $f }
        }
        [PSCustomObject]@{ Skill = $SkillSlug; Ready = ($missing.Count -eq 0); Present = $present; Missing = $missing } | ConvertTo-Json -Depth 4
        if ($missing.Count -gt 0) { exit 2 }
    }
    'InstallLocal' {
        git clone $RepoUrl $TargetDir
    }
}
