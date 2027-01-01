"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import {
  AlertCircle,
  AlertOctagon,
  ArrowLeft,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Download,
  Eye,
  FileSpreadsheet,
  Loader2,
  RefreshCw,
  RotateCcw,
  Search,
  Wrench,
  X,
} from "lucide-react";
import {
  AuditCertificatePayload,
  QuarantineSnapshot,
  RollbackPreflight,
  RunEvent,
  RunProgress,
  RunRecordsResponse,
  RunSummary,
  SelfHealPlan,
  StudioTransport,
} from "@/types/studio";
import { FooterErrorBanner, splitErrorMessage } from "./FooterErrorBanner";

interface Step4TransferReportProps {
  transport: StudioTransport;
  runId: string;
  targetConnId: string;
  targetProtocol: string;
  targetExportFormat: "xlsx" | "csv";
  events: RunEvent[];
  wsStatus: string;
  liveProgress?: RunProgress | null;
  initialRunSummary: RunSummary | null;
  reviewAfterStart?: boolean;
  aiEnabled?: boolean;
  onStartNewTransfer?: () => void;
  onEditMappings?: () => void;
  onBack: () => void;
  onToast?: (message: string, tone?: "success" | "info" | "error") => void;
  onRunSummaryChange: (summary: RunSummary) => void;
}

const PREP_EVENT_TYPES = new Set(["PHASE_STARTED", "SCHEMA_DISCOVERED", "GATE_PAUSED"]);
const EMPTY_TABLES_SUMMARY_TYPE = "EMPTY_TABLES_SUMMARY";

function reportKey(summary: RunSummary | null) {
  const report = summary?.reconciliation;
  return JSON.stringify([summary?.run_id, summary?.state, report?.report_revision,
    report?.execution_status, report?.verification_status, report?.passed]);
}

function coalesceTimelineEvents(events: RunEvent[]): RunEvent[] {
  const seenPrep = new Set<string>();
  const out: RunEvent[] = [];
  let emptyBatchTables = 0;
  let emptyBatchFirstTs = "";
  let emptyBatchRunId = "";

  for (const ev of events) {
    if (ev.event_type === "PROGRESS_UPDATED") {
      continue;
    }
    if (
      ev.event_type === "BATCH_PROGRESS" &&
      Number(ev.payload?.succeeded ?? 0) === 0 &&
      Number(ev.payload?.total ?? 0) === 0
    ) {
      emptyBatchTables += 1;
      if (!emptyBatchFirstTs) emptyBatchFirstTs = ev.timestamp_utc;
      if (!emptyBatchRunId) emptyBatchRunId = ev.run_id;
      continue;
    }
    const label = formatPlainEvent(ev);
    if (PREP_EVENT_TYPES.has(ev.event_type)) {
      if (seenPrep.has(label)) continue;
      seenPrep.add(label);
    } else if (
      out.length > 0 &&
      out[out.length - 1].event_type === ev.event_type &&
      formatPlainEvent(out[out.length - 1]) === label
    ) {
      continue;
    }
    out.push(ev);
  }
  if (emptyBatchTables > 0) {
    out.push({
      run_id: emptyBatchRunId,
      seq_no: -9000,
      event_type: EMPTY_TABLES_SUMMARY_TYPE as RunEvent["event_type"],
      payload: { count: emptyBatchTables },
      timestamp_utc: emptyBatchFirstTs || new Date().toISOString(),
    });
  }
  return out;
}

function formatPlainEvent(ev: RunEvent, options?: {
  isRunActivePause?: boolean;
  unverified?: boolean;
  incomplete?: boolean;
  undoBlocked?: boolean;
}): string {
  const p = ev.payload ?? {};
  if ((ev.event_type as string) === EMPTY_TABLES_SUMMARY_TYPE) {
    const cnt = Number(p.count ?? 0);
    return `Verified ${cnt} empty table${cnt === 1 ? "" : "s"} (0 records)`;
  }
  switch (ev.event_type) {
    case "PHASE_STARTED":
      return "Started preparing your transfer";
    case "SCHEMA_DISCOVERED":
      return "Checked table columns and transfer order";
    case "GATE_PAUSED":
      return options?.isRunActivePause
        ? "Waiting for confirmation before continuing"
        : "Review checkpoint approved";
    case "PROGRESS_UPDATED":
      return `${p.phase === "profiling" ? "Analyzed" : "Transferred"} table ${String(
        p.completed_tables ?? 0
      )} of ${String(p.total_tables ?? 0)} (${String(p.current_entity ?? "data")})`;
    case "BATCH_PROGRESS":
      return `Transferred ${String(p.succeeded ?? 0)} of ${String(p.total ?? 0)} records into ${String(p.entity ?? "destination")}`;
    case "CYCLE_PATCH_APPLIED":
      return `Linked circular references on ${String(p.entity ?? "table")}`;
    case "PASS2_PATCHED": {
      const count = Number(p.records_patched ?? 0);
      return `Linked ${count} circular reference${count === 1 ? "" : "s"} on ${String(
        p.entity ?? "table"
      )}`;
    }
    case "ROW_QUARANTINED":
      return `Paused ${String(p.entity ?? "record")} #${String(p.source_id ?? "")} for review`;
    case "SELF_HEAL_PROPOSED":
      return "Prepared an automatic fix for paused records";
    case "PARITY_VERIFIED":
      if (options?.incomplete || p.execution_status === "INCOMPLETE") return "Transfer incomplete";
      if (options?.undoBlocked) return "Destination evidence requires review";
      if (p.verification_status === "FAILED") return "Destination verification failed";
      if (options?.unverified || p.verification_status === "UNAVAILABLE") {
        return "Destination verification unavailable";
      }
      return p.passed
        ? "Accuracy check verified — 100% match at migration time"
        : "Accuracy check completed — review paused records";
    case "ROLLBACK_COMPLETED":
      if (options?.undoBlocked) return "Previous Undo requires review";
      return "Transfer undone and destination restored";
    case "RUN_COMPLETED":
      return options?.incomplete ? "Previous completion requires review" : "Migration completed";
    case "RUN_FAILED":
      return String(p.plain_english_reason ?? p.title ?? "Transfer stopped before completing");
    default:
      return ev.event_type;
  }
}

export function Step4TransferReport({
  transport,
  runId,
  targetConnId,
  targetProtocol,
  targetExportFormat,
  events,
  wsStatus,
  liveProgress = null,
  initialRunSummary,
  reviewAfterStart = false,
  aiEnabled = true,
  onStartNewTransfer,
  onEditMappings,
  onBack,
  onToast,
  onRunSummaryChange,
}: Step4TransferReportProps) {
  const [runSummary, setRunSummary] = useState<RunSummary | null>(initialRunSummary);
  const [summaryUnavailable, setSummaryUnavailable] = useState(false);
  const [reportModalOpen, setReportModalOpen] = useState(false);
  const [duplicatesCleaned, setDuplicatesCleaned] = useState(() =>
    (initialRunSummary?.reconciliation?.entities ?? []).reduce(
      (sum, e) => sum + (e.merged_duplicates_count ?? 0),
      0
    )
  );
  const [quarantine, setQuarantine] = useState<QuarantineSnapshot | null>(null);
  const [healPlan, setHealPlan] = useState<SelfHealPlan | null>(null);
  const initialReview = useRef(reviewAfterStart ? runId : null);
  const [rollbackPre, setRollbackPre] = useState<RollbackPreflight | null>(null);
  const [certData, setCertData] = useState<{
    json: AuditCertificatePayload;
    html: string;
  } | null>(null);

  const [showRawLog, setShowRawLog] = useState(false);
  const [showFixTech, setShowFixTech] = useState(false);
  const [expandedErrorGroups, setExpandedErrorGroups] = useState<Record<string, boolean>>({});
  const [fixing, setFixing] = useState(false);
  const [fixMessage, setFixMessage] = useState<string | null>(null);
  const [actionError, setActionError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);

  const reportActionError = (err: unknown, fallback: string) => {
    const split = splitErrorMessage(err, fallback);
    setActionError(split);
    onToast?.(split.summary, "error");
  };

  const [undoModalOpen, setUndoModalOpen] = useState(false);
  const [ackSeqGap, setAckSeqGap] = useState(false);
  const [undoing, setUndoing] = useState(false);
  const [showUndoTech, setShowUndoTech] = useState(false);
  const [rollbackFailure, setRollbackError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);
  const blocker =
    rollbackPre?.rollback_error ??
    (runSummary?.rollback_error?.code === "ROLLBACK_BLOCKED" ? runSummary.rollback_error : null);
  const rollbackError = blocker
    ? { summary: blocker.plain_english_reason, technical: blocker.technical_detail }
    : rollbackFailure;
  const [downloadingFile, setDownloadingFile] = useState(false);
  const [downloadingPdf, setDownloadingPdf] = useState(false);
  const [retrying, setRetrying] = useState(false);
  const [showStoppedTech, setShowStoppedTech] = useState(false);
  const [recordsData, setRecordsData] = useState<RunRecordsResponse | null>(null);
  const [crosswalkOpen, setCrosswalkOpen] = useState(false);
  const [crosswalkSearch, setCrosswalkSearch] = useState("");
  const [crosswalkStatusFilter, setCrosswalkStatusFilter] = useState("all");
  const [downloadingCrosswalk, setDownloadingCrosswalk] = useState(false);
  const fixingRef = useRef(false);
  const undoingRef = useRef(false);
  const openingUndoRef = useRef(false);
  const onRunSummaryChangeRef = useRef(onRunSummaryChange);
  onRunSummaryChangeRef.current = onRunSummaryChange;
  const detailsInFlightRef = useRef<string | null>(null);
  const terminalDetailsKeyRef = useRef<string | null>(null);
  const mountedRunRef = useRef<string | null>(null);

  const isTerminalRunState = (st?: string | null) =>
    st === "COMPLETED" ||
    st === "QUARANTINE_REVIEW" ||
    st === "FAILED" ||
    st === "ROLLED_BACK";

  const loadPostRunDetails = useCallback(
    async (summarySnapshot: RunSummary | null) => {
      const key = reportKey(summarySnapshot);
      if (!runId || detailsInFlightRef.current === key) return;
      detailsInFlightRef.current = key;
      setCertData(null);
      try {
        const [q, pre, cert, hygieneGate, recs] = await Promise.all([
          transport.getQuarantine(runId).catch(() => null),
          transport.getRollbackPreflight(runId).catch(() => null),
          transport.getCertificate(runId).catch(() => null),
          transport.getGateArtifact(runId, "hygiene_approval").catch(() => null),
          transport.getRunRecords
            ? transport.getRunRecords(runId, { limit: 200 }).catch(() => null)
            : Promise.resolve(null),
        ]);
        if (detailsInFlightRef.current !== key) return;
        setQuarantine(q);
        setRollbackPre(pre);
        const issued = cert?.json.reconciliation;
        const expected = summarySnapshot?.reconciliation;
        const unsupported = issued && issued.numeric_evidence_version !== 1 &&
          issued.entities.some(e => Object.keys(e.source_numeric_sums ?? {}).length ||
            Object.keys(e.target_numeric_sums ?? {}).length);
        if (!unsupported && issued?.report_revision === expected?.report_revision &&
          (!expected?.report_revision || (issued?.verification_status === expected.verification_status &&
            issued?.passed === expected.passed))) {
          setCertData(cert);
        }
        setRecordsData(recs);

        const reconMerged = (summarySnapshot?.reconciliation?.entities ?? []).reduce(
          (sum, e) => sum + (e.merged_duplicates_count ?? 0),
          0
        );
        const gateMergedMap =
          (hygieneGate?.payload?.merged_duplicates as Record<string, number> | undefined) ?? {};
        const gateMerged = Object.values(gateMergedMap).reduce((sum, n) => sum + (n ?? 0), 0);
        setDuplicatesCleaned(reconMerged || gateMerged);

        const hasDataValidationRows =
          q?.quarantined.some((item) => item.error_category !== "system_protocol") ?? false;
        const startedHere = initialReview.current === runId;
        if (isTerminalRunState(summarySnapshot?.state)) initialReview.current = null;
        if (
          startedHere && summarySnapshot?.state === "QUARANTINE_REVIEW" &&
          aiEnabled &&
          q &&
          hasDataValidationRows &&
          (q.quarantined.length > 0 || q.blocked_on_parent.length > 0)
        ) {
          const plan = await transport.proposeSelfHeal(runId).catch(() => null);
          if (detailsInFlightRef.current === key) setHealPlan(plan);
        } else {
          setHealPlan(null);
        }
      } finally {
        if (detailsInFlightRef.current === key) detailsInFlightRef.current = null;
      }
    },
    [transport, runId, aiEnabled]
  );

  const withdrawReport = useCallback(() => {
    terminalDetailsKeyRef.current = null;
    detailsInFlightRef.current = null;
    setSummaryUnavailable(true);
    setCertData(null);
    setReportModalOpen(false);
  }, []);
  const summaryRequest = useRef(0);
  const refreshAll = useCallback(async (force = true, fallback: RunSummary | null = null) => {
    if (!runId) return;
    const request = ++summaryRequest.current;
    const summary = await transport.getRunSummary(runId).catch(() => fallback);
    if (request !== summaryRequest.current || mountedRunRef.current !== runId) return;
    if (!summary) return withdrawReport();
    setSummaryUnavailable(false);
    setRunSummary(summary);
    onRunSummaryChangeRef.current(summary);
    const key = reportKey(summary);
    if (!force && (!isTerminalRunState(summary.state) || terminalDetailsKeyRef.current === key)) return;
    if (isTerminalRunState(summary.state)) terminalDetailsKeyRef.current = key;
    await loadPostRunDetails(summary);
  }, [transport, runId, loadPostRunDetails, withdrawReport]);

  const lastReportSeqRef = useRef(0);
  const previousStatus = useRef(wsStatus);
  useEffect(() => {
    const reconnected = previousStatus.current === "reconnecting" && wsStatus === "connected";
    previousStatus.current = wsStatus;
    if (!runId) return;
    if (mountedRunRef.current !== runId) {
      mountedRunRef.current = runId;
      lastReportSeqRef.current = 0;
      terminalDetailsKeyRef.current = null;
      detailsInFlightRef.current = null;
      setCertData(null);
      void refreshAll();
    } else if (reconnected) {
      // A report can be durable even when the event publisher stopped before sending it.
      initialReview.current = null;
      void refreshAll();
    }
  }, [runId, refreshAll, wsStatus]);

  useEffect(() => {
    if (!runId) return;
    // A cursor or a bounded live queue may deliver only the terminal frame.
    const latest = [...events].reverse().find(e => e.run_id === runId && (
      e.event_type === "PARITY_VERIFIED" || e.event_type === "ROLLBACK_COMPLETED" ||
      (e.payload?.report_revision && (e.event_type === "RUN_COMPLETED" || e.event_type === "RUN_FAILED"))
    ));
    if (!latest || latest.seq_no <= lastReportSeqRef.current) return;
    lastReportSeqRef.current = latest.seq_no;
    if (latest.event_type === "ROLLBACK_COMPLETED" ||
        (latest.payload?.report_revision && latest.payload.report_revision !== runSummary?.reconciliation?.report_revision)) {
      withdrawReport();
    }
    void refreshAll(false);
  }, [events, runId, refreshAll, withdrawReport, runSummary?.reconciliation?.report_revision]);

  const isTransferRunning =
    runSummary?.state === "RUNNING" ||
    runSummary?.state === "EXECUTING" ||
    runSummary?.state === "ROLLING_BACK" ||
    runSummary?.state === "DISCOVERING" ||
    runSummary?.state === "PROFILING" ||
    runSummary?.state === "SIMULATING";

  useEffect(() => {
    const rbErr = runSummary?.rollback_error;
    if (rbErr && runSummary?.state !== "ROLLED_BACK" && runSummary?.state !== "ROLLING_BACK") {
      setRollbackError({
        summary:
          rbErr.plain_english_reason ??
          "Undo paused before finishing — click Retry Undo to finish.",
        technical: rbErr.technical_detail ?? null,
      });
    } else if (runSummary?.state === "ROLLED_BACK") {
      setRollbackError(null);
    }
  }, [runSummary?.rollback_error, runSummary?.state]);

  useEffect(() => {
    if (!runId || !isTransferRunning) return;
    let pending = false;
    const timer = setInterval(() => {
      if (pending) return;
      pending = true;
      void refreshAll(false).finally(() => { pending = false; });
    }, 800);
    return () => clearInterval(timer);
  }, [runId, isTransferRunning, refreshAll]);

  const handleApplyFixAndRetry = async (preview: boolean) => {
    if (!runId || fixingRef.current) return;
    fixingRef.current = true;
    setFixing(true);
    setFixMessage(null);
    setActionError(null);
    try {
      const activePlan = healPlan ?? (await transport.proposeSelfHeal(runId));
      if (preview) {
        if (mountedRunRef.current === runId && terminalDetailsKeyRef.current === reportKey(runSummary)) {
          setHealPlan(activePlan);
        }
        return;
      }
      await transport.approveGate(runId, {
        gate: "quarantine_resolution",
        approver: "studio-operator",
        expected_artifact_hash: activePlan.artifact_hash,
      });
      const res = await transport.applySelfHeal(runId);
      const unblocked = res.unblocked_succeeded ?? 0;
      setFixMessage(
        `Applied fix: ${res.repaired_succeeded} record${res.repaired_succeeded === 1 ? "" : "s"} fixed${
          unblocked > 0 ? ` and ${unblocked} related record${unblocked === 1 ? "" : "s"} replayed` : ""
        }.`
      );
      await refreshAll();
    } catch (err) {
      reportActionError(err, preview ? "Could not prepare a fix." : "Could not apply fix.");
    } finally {
      fixingRef.current = false;
      setFixing(false);
    }
  };

  const triggerBlobDownload = (blob: Blob, filename: string) => {
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
  };

  const handleDownloadCleanedFile = async () => {
    setDownloadingFile(true);
    setActionError(null);
    try {
      const { blob, filename } = await transport.downloadExportFile(
        targetConnId,
        targetExportFormat
      );
      triggerBlobDownload(blob, filename);
    } catch (err) {
      reportActionError(err, "Could not download cleaned file.");
    } finally {
      setDownloadingFile(false);
    }
  };

  const handleDownloadReportPdf = async () => {
    if (downloadingPdf) return;
    setDownloadingPdf(true);
    setActionError(null);
    try {
      if (typeof transport.downloadCertificatePdf === "function") {
        const { blob, filename } = await transport.downloadCertificatePdf(runId);
        triggerBlobDownload(blob, filename);
      } else if (certData) {
        const blob = new Blob([certData.html], { type: "text/html" });
        triggerBlobDownload(blob, `${runId}-final-report.html`);
      }
    } catch (err) {
      reportActionError(err, "Could not download assurance report PDF.");
    } finally {
      setDownloadingPdf(false);
    }
  };

  const handleDownloadReportJson = () => {
    if (!certData) return;
    const blob = new Blob([JSON.stringify(certData.json, null, 2)], {
      type: "application/json",
    });
    triggerBlobDownload(blob, `${runId}-final-report.json`);
  };

  const handleDownloadCrosswalkCsv = async () => {
    if (downloadingCrosswalk) return;
    setDownloadingCrosswalk(true);
    setActionError(null);
    try {
      if (typeof transport.downloadRunRecordsCsv === "function") {
        const { blob, filename } = await transport.downloadRunRecordsCsv(runId);
        triggerBlobDownload(blob, filename);
      } else if (recordsData) {
        const esc = (v: string | null) => `"${String(v ?? "").replace(/"/g, '""')}"`;
        const lines = [
          "entity,target_entity,source_pk,target_id,status,error,updated_at",
          ...recordsData.items.map((r) =>
            [
              esc(r.entity),
              esc(r.target_entity),
              esc(r.source_pk),
              esc(r.target_id),
              esc(r.status),
              esc(r.error),
              esc(r.updated_at),
            ].join(",")
          ),
        ];
        triggerBlobDownload(
          new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" }),
          `GT-ADX-Crosswalk-${runId}.csv`
        );
      }
    } catch (err) {
      reportActionError(err, "Could not download record mapping CSV.");
    } finally {
      setDownloadingCrosswalk(false);
    }
  };

  const handleOpenUndoModal = async () => {
    if (openingUndoRef.current || undoingRef.current) return;
    openingUndoRef.current = true;
    setActionError(null);
    setShowUndoTech(false);
    try {
      const pre = await transport.getRollbackPreflight(runId);
      setRollbackPre(pre);
      if (pre.rollback_error) return;
      setAckSeqGap(!pre.requires_sequence_confirmation);
      setUndoModalOpen(true);
    } catch (err) {
      reportActionError(err, "Could not check undo requirements.");
    } finally {
      openingUndoRef.current = false;
    }
  };

  const handleConfirmUndo = async () => {
    if (undoingRef.current) return;
    undoingRef.current = true;
    setUndoing(true);
    setActionError(null);
    setRollbackError(null);
    try {
      const res = await transport.rollbackRun(runId, ackSeqGap, { background: true });
      setUndoModalOpen(false);
      if (res.status === "ROLLING_BACK" || res.state === "ROLLING_BACK") {
        ++summaryRequest.current;
        detailsInFlightRef.current = null;
        setCertData(null);
        setRunSummary((prev) =>
          prev
            ? { ...prev, state: "ROLLING_BACK", rollback_error: null, reconciliation: null }
            : {
                run_id: runId,
                state: "ROLLING_BACK",
                record_counts: {},
                decisions: [],
                reconciliation: null,
              }
        );
        onToast?.("Undoing transfer in the background...", "info");
        return;
      }
      if (
        res.state !== "ROLLED_BACK" ||
        (res.failed_count ?? 0) !== 0 ||
        res.error_message ||
        (res.total_wal_count != null && res.compensated_count !== res.total_wal_count)
      ) {
        const msg =
          res.error_message ??
          "Undo could not be confirmed. Review the destination records and transfer history.";
        setRollbackError({ summary: msg, technical: null });
        onToast?.(msg, "error");
        await refreshAll();
        return;
      }
      const count = res.compensated_count ?? 0;
      setRollbackError(null);
      setFixMessage(
        `Transfer undone (${count} destination change${count === 1 ? "" : "s"} reversed).`
      );
      await refreshAll();
    } catch (err) {
      setUndoModalOpen(false);
      const split = splitErrorMessage(err, "Could not undo transfer.");
      setRollbackError(split);
      reportActionError(err, "Could not undo transfer.");
      void transport
        .getRollbackPreflight(runId)
        .then((pre) => setRollbackPre(pre))
        .catch(() => null);
    } finally {
      undoingRef.current = false;
      setUndoing(false);
    }
  };

  const transferredCount =
    runSummary?.state === "ROLLED_BACK" ? 0 : (runSummary?.record_counts?.SUCCEEDED ?? 0);
  const pausedCount =
    (runSummary?.record_counts?.QUARANTINED ?? 0) +
    (runSummary?.record_counts?.BLOCKED_ON_PARENT ?? 0);

  const incomplete = runSummary?.reconciliation?.execution_status === "INCOMPLETE" ||
    runSummary?.failure_detail?.code === "EXECUTION_INCOMPLETE";
  const report = summaryUnavailable ? null : runSummary?.reconciliation;
  const numericReasons = report?.entities.flatMap((entity) => {
    const unsupported = report.numeric_evidence_version !== 1 &&
      (Object.keys(entity.source_numeric_sums ?? {}).length || Object.keys(entity.target_numeric_sums ?? {}).length);
    const reason = entity.numeric_reason ?? (unsupported
      ? "Numeric verification unavailable. The original calculation method is unknown." : null);
    return reason ? [`${entity.source_entity} → ${entity.target_entity} — ${reason}`] : [];
  }) ?? [];
  const unverified = summaryUnavailable || numericReasons.length > 0 || report?.verification_status === "UNAVAILABLE" ||
    report?.entities.some((e) => e.actual_target_rows === null);
  const undoBlocked = runSummary?.rollback_error?.code === "ROLLBACK_BLOCKED";
  // Preflight can rule out deletion without changing the current verification.
  const accuracyLabel =
    runSummary?.state === "ROLLED_BACK"
      ? "Undone"
      : runSummary?.state === "ROLLING_BACK"
        ? "Undoing..."
        : incomplete || runSummary?.state === "FAILED" || rollbackFailure || runSummary?.rollback_error ||
          runSummary?.reconciliation?.verification_status === "FAILED" ||
          (runSummary?.record_counts?.COMPENSATED ?? 0) > 0
          ? "Review Required"
          : runSummary?.state === "QUARANTINE_REVIEW" || pausedCount > 0
            ? "Paused"
            : runSummary?.state === "COMPLETED"
              ? unverified
                ? "Unavailable"
                : runSummary?.reconciliation?.passed !== true
                  ? "Review Required"
                  : "100% Match"
              : "Pending";

  const hasPausedRecords =
    (quarantine?.quarantined.length ?? 0) > 0 ||
    (quarantine?.blocked_on_parent.length ?? 0) > 0;

  const currentEvents = events.filter((event) => {
    if (event.run_id !== runId) return false;
    const parity = event.event_type === "PARITY_VERIFIED";
    const completion = event.event_type === "RUN_COMPLETED";
    const failed = event.event_type === "RUN_FAILED" && (event.payload?.report_revision ||
      event.payload?.code === "PARITY_CHECK_FAILED" || event.payload?.code === "EXECUTION_INCOMPLETE");
    if (!parity && !completion && !failed) return true;
    if (summaryUnavailable) return false;
    if (runSummary?.state === "ROLLED_BACK" || runSummary?.state === "ROLLING_BACK" ||
        runSummary?.rollback_error || runSummary?.record_counts.COMPENSATED) return false;
    if (event.payload?.report_revision !== report?.report_revision) return false;
    if (!report) return parity && !event.payload?.verification_status &&
      !event.payload?.execution_status && runSummary?.state === "COMPLETED";
    if (completion) return runSummary?.state === "COMPLETED" && !incomplete &&
      !numericReasons.length && report.verification_status !== "FAILED";
    if (parity && event.payload?.verification_status === "VERIFIED" && unverified) return false;
    return !parity || !event.payload?.passed || accuracyLabel === "100% Match";
  });

  return (
    <div className="flex-1 flex flex-col gap-8">
      <div className="flex-1 space-y-8 pb-4">
        {/* Page Title */}
      <div className="space-y-1.5">
        <h1 className="text-2xl font-semibold text-gt-ink tracking-tight">
          Transfer &amp; report
        </h1>
        <p className="text-sm text-gt-slate">
          Monitor your transfer results, fix any paused records, and download your cleaned file or
          final report.
        </p>
      </div>

      {/* 4 Airy Top Summary Numbers */}
      <div className="space-y-3">
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-4" data-testid="summary-metrics-grid">
          <div className="bg-white border border-gt-border rounded-lg p-5">
            <div className="text-xs font-medium text-gt-slate">{unverified ? "Writes acknowledged" : "Transferred"}</div>
            <div
              data-testid="metric-transferred"
              className="text-2xl font-semibold text-gt-ink mt-1"
            >
              {transferredCount.toLocaleString()}
            </div>
          </div>
          <div className="bg-white border border-gt-border rounded-lg p-5">
            <div className="text-xs font-medium text-gt-slate">Duplicates Cleaned</div>
            <div
              data-testid="metric-duplicates-cleaned"
              className="text-2xl font-semibold text-gt-ink mt-1"
            >
              {duplicatesCleaned.toLocaleString()}
            </div>
          </div>
          <div className="bg-white border border-gt-border rounded-lg p-5">
            <div className="text-xs font-medium text-gt-slate">Paused for Review</div>
            <div
              data-testid="metric-paused-review"
              className={`text-2xl font-semibold mt-1 ${
                pausedCount > 0 ? "text-gt-amber" : "text-gt-ink"
              }`}
            >
              {pausedCount.toLocaleString()}
            </div>
          </div>
          <div className="bg-white border border-gt-border rounded-lg p-5">
            <div className="text-xs font-medium text-gt-slate">Accuracy Check</div>
            <div
              data-testid="metric-accuracy-check"
              className={`text-2xl font-semibold mt-1 ${
                accuracyLabel === "100% Match"
                  ? "text-gt-teal"
                  : accuracyLabel === "Paused"
                    ? "text-gt-amber"
                    : accuracyLabel === "Review Required"
                      ? "text-gt-coral"
                      : "text-gt-ink"
              }`}
            >
              {accuracyLabel}
            </div>
          </div>
        </div>

        {numericReasons.map(reason => <p key={reason} className="text-sm text-gt-slate">{reason}</p>)}
        {report?.entities.flatMap(entity =>
          entity.check_issues?.filter(issue => issue.kind !== "financial").map(issue => (
            <p key={JSON.stringify([entity.source_entity, issue.kind, issue.field])}
              className="text-sm break-words text-gt-slate">
              {entity.source_entity} &rarr; {entity.target_entity} / {issue.message}
            </p>
          ))
        )}
        {report?.numeric_evidence_version === 1 && report.entities.flatMap(entity =>
          Object.entries(entity.source_numeric_sums ?? {}).map(([field, expected]) => {
            const observed = entity.target_numeric_sums?.[field];
            if (observed == null || entity.numeric_reason) return null;
            return (
              <section key={JSON.stringify([entity.source_entity, field])}
                className="p-5 rounded-lg border border-gt-border bg-white text-sm break-words">
                <h2 className="font-semibold">
                  {entity.source_entity} &rarr; {entity.target_entity} / Unitless total {field}
                </h2>
                <p className="mt-2 tabular-nums">
                  Expected <strong>{expected}</strong> &middot; Observed <strong>{observed}</strong>
                </p>
              </section>
            );
          })
        )}
        {report?.entities.flatMap(entity =>
          entity.financial_checks?.map(check => (
            <section key={JSON.stringify([entity.source_entity, check.amount_field])}
              className="p-5 rounded-lg border border-gt-border bg-white text-sm break-words">
              <div className="flex flex-wrap items-baseline justify-between gap-2">
                <h2 className="font-semibold">
                  {entity.source_entity} &rarr; {entity.target_entity} / {check.amount_field}
                </h2>
                <strong className={check.verification_status === "FAILED" ? "text-gt-coral" :
                  check.verification_status === "VERIFIED" ? "text-gt-teal" : "text-gt-amber"}>
                  {check.verification_status}
                </strong>
              </div>
              <p className="mt-2 text-gt-slate">
                {check.fixed_currency ? `Fixed currency assumption ${check.fixed_currency}` :
                  `Currency field ${check.currency_field}`} &middot; Precision {check.precision} &middot; Scale {check.scale}
              </p>
              <p>Observed pairs {check.observed_count ?? "N/A"} of {check.expected_count} &middot; Mismatches {check.mismatch_count ?? "N/A"}</p>
              {check.reasons.map(reason => <p key={reason}>{reason}</p>)}
              {check.buckets.length > 0 && (
                <div className="overflow-x-auto mt-3">
                  <table className="w-full text-right tabular-nums">
                    <thead><tr>
                      <th className="text-left">Currency</th>
                      <th>Expected rows</th><th>Expected total</th>
                      <th>Observed rows</th><th>Observed total</th>
                    </tr></thead>
                    <tbody>{check.buckets.map(bucket => (
                      <tr key={bucket.currency} className="border-t border-gt-border">
                        <th className="py-2 text-left">{bucket.currency}</th>
                        <td>{bucket.expected_count}</td><td>{bucket.expected_sum}</td>
                        <td>{bucket.observed_count ?? "N/A"}</td><td>{bucket.observed_sum ?? "N/A"}</td>
                      </tr>
                    ))}</tbody>
                  </table>
                </div>
              )}
            </section>
          )) ?? []
        )}

        {/* Sleek Completion Progress Bar */}
        {(() => {
          const isRolledBack = runSummary?.state === "ROLLED_BACK";
          const isFailed =
            runSummary?.state === "FAILED" || report?.verification_status === "FAILED" ||
            Boolean(runSummary?.failure_detail);
          const latestEvtProg = [...events]
            .reverse()
            .find((e) => e.event_type === "PROGRESS_UPDATED")?.payload as RunProgress | undefined;
          const summaryProg = runSummary?.live_progress ?? runSummary?.progress ?? null;
          const liveProg =
            (liveProgress?.phase === "transferring" ? liveProgress : null) ??
            (summaryProg?.phase === "transferring" ? summaryProg : null) ??
            latestEvtProg ??
            liveProgress ??
            summaryProg ??
            null;
          const isZeroRowDone =
            runSummary?.state === "COMPLETED" && transferredCount === 0 && pausedCount === 0;
          const denom = Math.max(1, transferredCount + pausedCount);
          const pct = isRolledBack || incomplete
            ? 0
            : isTransferRunning
              ? liveProg && liveProg.total_tables > 0
                ? Math.min(99, Math.round((liveProg.completed_tables / liveProg.total_tables) * 100))
                : 15
              : isZeroRowDone
                ? 100
                : Math.round((transferredCount / denom) * 100);
          return (
            <div
              data-testid="step4-live-progress"
              className="bg-white border border-gt-border rounded-md px-4 py-2.5 flex items-center gap-3 text-xs"
            >
              {isTransferRunning && (
                <Loader2 className="w-3.5 h-3.5 animate-spin text-gt-purple shrink-0" strokeWidth={1.75} />
              )}
              <div className="flex-1 h-1.5 rounded-full bg-gt-canvas overflow-hidden">
                <div
                  className={`h-full rounded-full transition-all duration-300 ${
                    isRolledBack || isFailed
                      ? "bg-gt-coral"
                      : isTransferRunning
                        ? "bg-gt-purple"
                        : pausedCount > 0 || unverified
                          ? "bg-gt-amber"
                          : "bg-gt-teal"
                  }`}
                  style={{ width: `${pct}%` }}
                />
              </div>
              <span className="text-gt-slate font-medium whitespace-nowrap">
                {isRolledBack
                  ? "0% — Transfer undone"
                  : incomplete
                    ? "Transfer incomplete"
                  : isFailed
                    ? runSummary?.reconciliation?.verification_status === "FAILED"
                      ? "Destination verification failed"
                      : `${pct}% transferred before stopping`
                    : runSummary?.state === "ROLLING_BACK"
                      ? liveProg?.phase === "rolling_back" && (liveProg.total_rows ?? 0) > 0
                        ? `Undoing transfer (${liveProg.rows_processed ?? 0} of ${liveProg.total_rows} records)...`
                        : "Undoing transfer..."
                      : isTransferRunning
                        ? liveProg
                          ? `Transferring table ${liveProg.completed_tables} of ${liveProg.total_tables}${
                              liveProg.current_entity ? ` (${liveProg.current_entity})` : ""
                            }`
                          : "Transferring records..."
                        : undoBlocked
                          ? "Destination evidence requires review"
                        : unverified || (!report && runSummary?.state === "COMPLETED")
                          ? "Destination verification unavailable"
                          : isZeroRowDone
                            ? "0 rows needed transfer (excluded by filters)"
                            : `${pct}% transferred cleanly`}
              </span>
            </div>
          );
        })()}
      </div>

      {(runSummary?.state === "FAILED" || Boolean(runSummary?.failure_detail)) && (() => {
        const fd = runSummary?.failure_detail;
        const rawTech = fd?.technical_detail ?? runSummary?.error ?? null;
        return (
          <div
            data-testid="transfer-stopped-card"
            className="bg-white border border-gt-coral rounded-lg p-6 space-y-3.5"
          >
            <div className="flex items-start gap-2.5">
              <AlertOctagon className="w-5 h-5 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.75} />
              <div className="min-w-0 flex-1 space-y-1">
                <h2 className="text-base font-semibold text-gt-ink">
                  Transfer Stopped
                  {fd?.title ? ` — ${fd.title}` : ""}
                </h2>
                <p className="text-sm text-gt-ink">
                  {fd?.plain_english_reason ??
                    runSummary?.error ??
                    "The transfer stopped before finishing."}
                </p>
                {fd?.suggested_fix && (
                  <p className="text-xs text-gt-slate">{fd.suggested_fix}</p>
                )}
              </div>
            </div>

            {rawTech && (
              <div>
                <button
                  type="button"
                  onClick={() => setShowStoppedTech((v) => !v)}
                  data-testid="stopped-tech-toggle-btn"
                  className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink"
                >
                  {showStoppedTech ? (
                    <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                  ) : (
                    <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                  )}
                  <span>Show technical details</span>
                </button>
                {showStoppedTech && (
                  <pre
                    data-testid="stopped-tech-detail"
                    className="mt-2 p-2.5 rounded bg-gt-canvas border border-gt-border text-[11px] font-mono text-gt-slate whitespace-pre-wrap break-all"
                  >
                    {rawTech}
                  </pre>
                )}
              </div>
            )}

            <div className="flex flex-wrap items-center gap-2.5 pt-1">
              <button
                type="button"
                disabled={retrying}
                data-testid="retry-transfer-btn"
                onClick={async () => {
                  if (retrying) return;
                  setRetrying(true);
                  setActionError(null);
                  try {
                    const res = await transport.resumeRun(runId, { background: true });
                    await refreshAll(false, res);
                    onToast?.("Retrying transfer from last checkpoint.", "info");
                  } catch (err) {
                    reportActionError(err, "Could not retry transfer.");
                  } finally {
                    setRetrying(false);
                  }
                }}
                className="px-4 py-2 rounded-md bg-gt-purple text-white text-xs font-semibold hover:bg-gt-purple/90 disabled:opacity-50 inline-flex items-center gap-1.5"
              >
                {retrying ? (
                  <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.75} />
                ) : (
                  <RefreshCw className="w-3.5 h-3.5" strokeWidth={1.5} />
                )}
                <span>{retrying ? "Retrying..." : "Retry Transfer"}</span>
              </button>
              {onEditMappings && (
                <button
                  type="button"
                  data-testid="edit-field-matches-btn"
                  onClick={onEditMappings}
                  className="px-4 py-2 rounded-md border border-gt-border bg-white text-xs font-semibold text-gt-ink hover:bg-gt-canvas"
                >
                  Edit Field Matches
                </button>
              )}
              {onStartNewTransfer && (
                <button
                  type="button"
                  data-testid="stopped-start-new-btn"
                  onClick={onStartNewTransfer}
                  className="px-4 py-2 rounded-md border border-gt-border bg-white text-xs font-medium text-gt-slate hover:text-gt-ink hover:bg-gt-canvas"
                >
                  Start New Transfer
                </button>
              )}
            </div>
          </div>
        );
      })()}

      {rollbackError && (
        <div
          role="alert"
          data-testid="rollback-error-banner"
          className="border border-gt-coral bg-red-50/80 rounded-md p-4 text-xs text-gt-ink space-y-2"
        >
          <div className="flex flex-wrap items-start justify-between gap-2">
            <div className="flex items-start gap-2 min-w-0">
              <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.75} />
              <div className="space-y-0.5">
                <div className="font-semibold text-gt-ink">
                  {blocker?.title ?? "Undo did not finish"}
                </div>
                <div>{rollbackError.summary}</div>
              </div>
            </div>
            {!blocker && (
              <button
                type="button"
                disabled={undoing || (rollbackPre?.applied_wal_count ?? 1) === 0}
                onClick={() => void handleOpenUndoModal()}
                data-testid="retry-undo-btn"
                className="px-3 py-1.5 rounded-md border border-gt-coral bg-white text-gt-coral hover:bg-red-50 text-xs font-semibold shrink-0 disabled:opacity-40"
              >
                Retry Undo
              </button>
            )}
          </div>
          {rollbackError.technical && (
            <details className="pl-6 text-[11px] text-gt-slate">
              <summary className="cursor-pointer font-medium hover:text-gt-ink">
                Show technical details
              </summary>
              <pre
                data-testid="rollback-error-tech-detail"
                className="mt-1.5 p-2 rounded bg-white border border-gt-border font-mono text-[11px] whitespace-pre-wrap break-all"
              >
                {rollbackError.technical}
              </pre>
            </details>
          )}
        </div>
      )}

      {fixMessage && (
        <div
          data-testid="step4-status-banner"
          className="border border-gt-teal/50 bg-teal-50/50 rounded-md p-4 text-xs text-gt-ink flex items-center gap-2"
        >
          <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
          <span>{fixMessage}</span>
        </div>
      )}

      {/* Fix Paused Records Card */}
      {hasPausedRecords && (() => {
        const groupsMap = new Map<
          string,
          {
            key: string;
            category: "data_validation" | "system_protocol";
            humanSummary: string;
            rawErrors: string[];
            records: NonNullable<typeof quarantine>["quarantined"];
          }
        >();
        for (const q of quarantine?.quarantined ?? []) {
          const cat = q.error_category ?? "data_validation";
          const rawErr = String(q.error_message ?? "");
          const rawSummary =
            q.human_summary ?? "Destination validation rule paused this record.";
          let displaySummary = rawSummary;
          if (/malformed_id/i.test(rawErr) || /malformed id/i.test(rawSummary)) {
            const bracketMatch = rawErr.match(/\[([A-Za-z0-9_]+)\]/);
            const fieldColMatch = rawErr.match(/of type reference[:\s]+([A-Za-z0-9_]+)/i);
            const targetCol = bracketMatch?.[1] ?? fieldColMatch?.[1] ?? "";
            displaySummary = targetCol
              ? `Invalid reference value on ${targetCol}`
              : "Invalid reference value";
          }
          const templateKey = displaySummary
            .replace(/\b\d{1,2}[-/][A-Za-z]{3,9}[-/]\d{2,4}\b/g, "<DATE>")
            .replace(/\b\d{4}-\d{2}-\d{2}(?:[T ][0-9:.+-Z]+)?\b/g, "<DATE>")
            .replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g, "<EMAIL>")
            .replace(/\b(?:00|01|a0)[A-Za-z0-9]{13,16}\b/g, "<ID>")
            .replace(/'[^']*'/g, "'<VAL>'")
            .replace(/\b\d+(?:\.\d+)?\b/g, "<NUM>")
            .replace(/\s+/g, " ")
            .trim();
          const sigKey = `${cat}::${templateKey}`;
          let existing = groupsMap.get(sigKey);
          if (!existing) {
            existing = {
              key: sigKey,
              category: cat,
              humanSummary: displaySummary,
              rawErrors: [],
              records: [],
            };
            groupsMap.set(sigKey, existing);
          }
          existing.records.push(q);
          if (q.error_message && !existing.rawErrors.includes(q.error_message)) {
            existing.rawErrors.push(q.error_message);
          }
        }
        const errorGroups = Array.from(groupsMap.values());
        const hasOnlyProtocolErrors =
          errorGroups.length > 0 &&
          errorGroups.every((g) => g.category === "system_protocol");
        const preview = !healPlan && Boolean(report?.report_revision || numericReasons.length);
        const uniqueRawErrors = Array.from(
          new Set(errorGroups.flatMap((g) => g.rawErrors))
        );

        return (
        <section
          data-testid="fix-paused-records-card"
          className="bg-white border border-gt-amber rounded-lg p-6 space-y-4"
        >
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="space-y-1">
              <h2 className="text-base font-semibold text-gt-ink flex items-center gap-2">
                <AlertOctagon className="w-4 h-4 text-gt-amber" strokeWidth={1.75} />
                <span>Fix Paused Records</span>
              </h2>
              <p className="text-sm text-gt-slate">
                {hasOnlyProtocolErrors
                  ? "Some records were paused by a destination connection or request policy rather than invalid field data."
                  : aiEnabled
                    ? "Some records were paused by destination validation rules. Review the suggested fix and retry in one click."
                    : "Some records were paused by destination validation rules. Review the details below to fix them in your source data."}
              </p>
            </div>
            {aiEnabled && !hasOnlyProtocolErrors && (
              <button
                type="button"
                disabled={fixing}
                onClick={() => void handleApplyFixAndRetry(preview)}
                data-testid="apply-fix-retry-btn"
                className="px-4 py-2 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold inline-flex items-center gap-1.5 disabled:opacity-50 shrink-0"
              >
                {fixing ? (
                  <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.5} />
                ) : (
                  <Wrench className="w-3.5 h-3.5" strokeWidth={1.5} />
                )}
                <span>{preview ? (fixing ? "Preparing..." : "Preview fix") :
                  (fixing ? "Applying..." : "Apply Fix & Retry")}</span>
              </button>
            )}
          </div>

          {!aiEnabled && !hasOnlyProtocolErrors && (
            <div
              data-testid="ai-repair-disabled-note"
              className="border border-gt-border bg-gt-canvas/60 rounded-md px-3.5 py-2.5 text-xs text-gt-slate"
            >
              Automatic AI fix suggestions require an AI model to be configured on the server.
            </div>
          )}

          {hasOnlyProtocolErrors && (
            <div
              data-testid="protocol-error-guidance-note"
              className="border border-gt-amber/60 bg-amber-50/50 rounded-md px-3.5 py-2.5 text-xs text-gt-ink"
            >
              System/request errors cannot be repaired by editing row data. Check destination permissions, API settings, or technical details below, then retry.
            </div>
          )}

          <div className="space-y-2.5 text-xs">
            {errorGroups.map((group, gIdx) => {
              const isExpanded = Boolean(expandedErrorGroups[group.key]);
              const isSingle = group.records.length === 1;
              const isProtocol = group.category === "system_protocol";
              return (
                <div
                  key={group.key}
                  data-testid={`paused-error-group-${gIdx}`}
                  className={`border rounded-md p-3 space-y-1.5 ${
                    isProtocol
                      ? "border-gt-amber/60 bg-amber-50/40"
                      : "border-gt-coral/50 bg-red-50/40"
                  }`}
                >
                  {isSingle ? (
                    <>
                      <div className="font-semibold text-gt-ink">
                        {group.records[0].entity} #{group.records[0].source_id}
                      </div>
                      <div className="text-gt-ink">{group.humanSummary}</div>
                    </>
                  ) : (
                    <>
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <span className="font-semibold text-gt-ink">
                          {group.records.length} records paused — {group.humanSummary}
                        </span>
                        <button
                          type="button"
                          onClick={() =>
                            setExpandedErrorGroups((prev) => ({
                              ...prev,
                              [group.key]: !prev[group.key],
                            }))
                          }
                          data-testid={`inspect-error-group-${gIdx}`}
                          className="text-[11px] font-medium text-gt-purple hover:underline shrink-0"
                        >
                          {isExpanded ? "Hide records" : "Click to inspect records"}
                        </button>
                      </div>
                      {isExpanded && (
                        <div className="max-h-36 overflow-y-auto pt-1 flex flex-wrap gap-1.5">
                          {group.records.slice(0, 100).map((rec) => (
                            <span
                              key={`${rec.entity}-${rec.source_id}`}
                              className="px-2 py-0.5 rounded bg-white border border-gt-border text-[11px] text-gt-ink"
                            >
                              {rec.entity} #{rec.source_id}
                            </span>
                          ))}
                          {group.records.length > 100 && (
                            <span className="text-[11px] text-gt-slate px-1 py-0.5">
                              +{group.records.length - 100} more
                            </span>
                          )}
                        </div>
                      )}
                    </>
                  )}
                </div>
              );
            })}

            {(quarantine?.blocked_on_parent.length ?? 0) > 0 && (
              <div className="border border-gt-border rounded-md p-3 bg-gt-canvas/40 space-y-1.5">
                <div className="font-semibold text-gt-ink">
                  Related records waiting on parent fix ({quarantine?.blocked_on_parent.length})
                </div>
                {quarantine?.blocked_on_parent.map((child) => (
                  <div key={`${child.entity}-${child.source_id}`} className="text-gt-slate">
                    {child.entity} #{child.source_id} — Waiting on related record
                  </div>
                ))}
              </div>
            )}
          </div>

          {aiEnabled && !hasOnlyProtocolErrors && healPlan && healPlan.proposals.length > 0 && (
            <div className="border border-gt-border rounded-md p-4 bg-gt-canvas/50 space-y-2 text-xs">
              <div className="font-semibold text-gt-ink">Suggested automatic fix</div>
              {healPlan.proposals.map((p) => (
                <div key={p.error_signature} className="space-y-1">
                  <p className="text-gt-ink">{p.human_fix_summary ?? p.rationale}</p>
                </div>
              ))}
            </div>
          )}

          {(uniqueRawErrors.length > 0 ||
            (aiEnabled && healPlan && healPlan.proposals.length > 0)) && (
            <div>
              <button
                type="button"
                onClick={() => setShowFixTech((v) => !v)}
                data-testid="toggle-fix-tech-btn"
                className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink"
              >
                {showFixTech ? (
                  <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                ) : (
                  <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                )}
                <span>Show technical details</span>
              </button>
              {showFixTech && (
                <div className="mt-2 space-y-2">
                  {uniqueRawErrors.length > 0 && (
                    <pre
                      data-testid="paused-tech-errors-pre"
                      className="p-2.5 rounded bg-white border border-gt-border font-mono text-[11px] text-gt-slate overflow-x-auto max-h-40 overflow-y-auto whitespace-pre-wrap"
                    >
                      {uniqueRawErrors.join("\n")}
                    </pre>
                  )}
                  {aiEnabled && healPlan && healPlan.proposals.length > 0 && (
                    <pre className="p-2.5 rounded bg-white border border-gt-border font-mono text-[11px] text-gt-slate overflow-x-auto">
                      {healPlan.proposals
                        .map((p) => `${p.rationale}\nSET ${p.target_field} = ${p.repair_sql}`)
                        .join("\n\n")}
                    </pre>
                  )}
                </div>
              )}
            </div>
          )}
        </section>
        );
      })()}

      {/* Transferred Records & Destination IDs (Collapsed by default) */}
      <section
        data-testid="crosswalk-panel"
        className="bg-white border border-gt-border rounded-lg p-6 space-y-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-3">
          <button
            type="button"
            data-testid="crosswalk-toggle-btn"
            onClick={() => setCrosswalkOpen((v) => !v)}
            className="flex items-center gap-2 text-left text-base font-semibold text-gt-ink hover:text-gt-purple"
          >
            {crosswalkOpen ? (
              <ChevronDown className="w-4 h-4 shrink-0 text-gt-slate" strokeWidth={1.75} />
            ) : (
              <ChevronRight className="w-4 h-4 shrink-0 text-gt-slate" strokeWidth={1.75} />
            )}
            <span>
              {unverified ? "Acknowledged Writes" : "Transferred Records"} &amp; Destination IDs (
              {(recordsData?.total ?? transferredCount + pausedCount).toLocaleString()})
            </span>
          </button>

          <button
            type="button"
            data-testid="download-crosswalk-btn"
            disabled={downloadingCrosswalk || (!recordsData && !transport.downloadRunRecordsCsv)}
            onClick={() => void handleDownloadCrosswalkCsv()}
            className="px-3 py-1.5 rounded-md border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-50 inline-flex items-center gap-1.5"
          >
            {downloadingCrosswalk ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.75} />
            ) : (
              <Download className="w-3.5 h-3.5" strokeWidth={1.5} />
            )}
            <span>Download Crosswalk (CSV)</span>
          </button>
        </div>

        {crosswalkOpen && (() => {
          const allItems = recordsData?.items ?? [];
          const qNorm = crosswalkSearch.trim().toLowerCase();
          const shownItems = allItems.filter((item) => {
            if (crosswalkStatusFilter !== "all" && item.status !== crosswalkStatusFilter) {
              return false;
            }
            if (!qNorm) return true;
            return (
              item.entity.toLowerCase().includes(qNorm) ||
              item.target_entity.toLowerCase().includes(qNorm) ||
              item.source_pk.toLowerCase().includes(qNorm) ||
              (item.target_id ?? "").toLowerCase().includes(qNorm)
            );
          });
          const formatCrosswalkStatus = (st: string) => {
            if (st === "REVIEW_REQUIRED") return "Review required";
            if (st === "SUCCEEDED") return unverified ? "Acknowledged" : "Transferred";
            if (st === "ROLLED_BACK" || st === "COMPENSATED") return "Undone";
            if (st === "QUARANTINED" || st === "REJECTED") return "Paused";
            if (st === "BLOCKED_ON_PARENT") return "Waiting on parent";
            return st;
          };
          return (
            <div data-testid="crosswalk-table-panel" className="space-y-3 pt-1">
              <div className="flex flex-wrap items-center gap-2.5">
                <div className="relative flex-1 min-w-[200px]">
                  <Search
                    className="w-3.5 h-3.5 text-gt-slate absolute left-2.5 top-1/2 -translate-y-1/2"
                    strokeWidth={1.5}
                  />
                  <input
                    type="text"
                    value={crosswalkSearch}
                    onChange={(e) => setCrosswalkSearch(e.target.value)}
                    placeholder="Search source ID, destination ID, or table..."
                    data-testid="crosswalk-search-input"
                    className="w-full pl-8 pr-3 py-1.5 rounded-md border border-gt-border text-xs text-gt-ink focus:outline-none focus:ring-1 focus:ring-gt-purple"
                  />
                </div>
                <select
                  aria-label="Filter records by status"
                  value={crosswalkStatusFilter}
                  onChange={(e) => setCrosswalkStatusFilter(e.target.value)}
                  data-testid="crosswalk-status-select"
                  className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white text-xs text-gt-ink focus:outline-none focus:ring-1 focus:ring-gt-purple"
                >
                  <option value="all">All statuses</option>
                  <option value="SUCCEEDED">{unverified ? "Acknowledged" : "Transferred"}</option>
                  <option value="QUARANTINED">Paused</option>
                  <option value="BLOCKED_ON_PARENT">Waiting on parent</option>
                  <option value="ROLLED_BACK">Undone</option>
                  <option value="REVIEW_REQUIRED">Review required</option>
                </select>
              </div>

              {shownItems.length === 0 ? (
                <div className="border border-gt-border rounded-md px-4 py-3 text-xs text-gt-slate">
                  No matching record mappings available yet.
                </div>
              ) : (
                <div className="border border-gt-border rounded-md max-h-[360px] overflow-y-auto">
                  <table className="w-full text-left border-collapse text-xs">
                    <thead className="bg-gt-canvas sticky top-0 border-b border-gt-border text-[11px] font-semibold text-gt-slate">
                      <tr>
                        <th className="px-3 py-2">Table</th>
                        <th className="px-3 py-2">Source ID</th>
                        <th className="px-3 py-2">Destination ID</th>
                        <th className="px-3 py-2">Status</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-gt-border">
                      {shownItems.map((row) => {
                        const badgeClass =
                          row.status === "SUCCEEDED"
                            ? "bg-gt-teal/15 text-gt-teal"
                            : row.status === "ROLLED_BACK" || row.status === "COMPENSATED"
                              ? "bg-gt-coral/15 text-gt-coral"
                              : "bg-gt-amber/15 text-gt-amber";
                        return (
                          <tr key={`${row.entity}:${row.source_pk}`} className="bg-white">
                            <td className="px-3 py-2 text-gt-ink font-medium whitespace-nowrap">
                              {row.entity}
                              {row.target_entity !== row.entity ? ` -> ${row.target_entity}` : ""}
                            </td>
                            <td className="px-3 py-2 font-mono text-gt-slate">{row.source_pk}</td>
                            <td className="px-3 py-2 font-mono text-gt-ink">
                              {row.target_id ?? "—"}
                            </td>
                            <td className="px-3 py-2 whitespace-nowrap">
                              <span
                                className={`inline-flex px-2 py-0.5 rounded-full text-[11px] font-semibold ${badgeClass}`}
                              >
                                {formatCrosswalkStatus(row.status)}
                              </span>
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          );
        })()}
      </section>

      {/* Transfer Timeline */}
      <section
        data-testid="transfer-timeline-card"
        className="bg-white border border-gt-border rounded-lg p-6 space-y-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-base font-semibold text-gt-ink">Transfer Timeline</h2>
            <p className="text-xs text-gt-slate">
              Live activity log ({wsStatus === "connected" ? "Live updates active" : "Synced"})
            </p>
          </div>
          <button
            type="button"
            onClick={() => setShowRawLog((p) => !p)}
            data-testid="toggle-raw-log-btn"
            className="inline-flex items-center gap-1 text-xs font-medium text-gt-slate hover:text-gt-ink"
          >
            {showRawLog ? (
              <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
            ) : (
              <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
            )}
            <span>View raw log</span>
          </button>
        </div>

        {(() => {
          const isRunActivePause = Boolean(runSummary?.state?.startsWith("AWAITING_"));
          const displayEvents = coalesceTimelineEvents(currentEvents);
          if (displayEvents.length === 0) {
            return (
              <div className="border border-gt-border rounded-md px-4 py-3 text-xs text-gt-slate">
                No activity events recorded yet.
              </div>
            );
          }
          return (
            <div
              data-testid="transfer-timeline-scroll"
              className="border border-gt-border rounded-md p-4 bg-gt-canvas/30 space-y-2.5 max-h-[400px] overflow-y-auto"
            >
              {displayEvents.map((ev) => {
                const isFailedEv = ev.event_type === "RUN_FAILED";
                const isWarn =
                  ev.event_type === "ROW_QUARANTINED" ||
                  (ev.event_type === "GATE_PAUSED" && isRunActivePause);
                const isUndo = ev.event_type === "ROLLBACK_COMPLETED";
                const Icon = isUndo
                  ? RotateCcw
                  : isWarn || isFailedEv
                    ? AlertOctagon
                    : CheckCircle2;
                const iconColor =
                  isUndo || isFailedEv
                    ? "text-gt-coral"
                    : isWarn
                      ? "text-gt-amber"
                      : "text-gt-teal";
                return (
                  <div
                    key={ev.seq_no}
                    data-testid={`timeline-event-${ev.seq_no}`}
                    className="flex items-center justify-between gap-3 text-xs bg-white border border-gt-border rounded-md px-3.5 py-2.5"
                  >
                    <div className="flex items-center gap-2.5 min-w-0">
                      <Icon className={`w-3.5 h-3.5 shrink-0 ${iconColor}`} strokeWidth={1.75} />
                      <span className="text-gt-ink truncate">
                        {formatPlainEvent(ev, { isRunActivePause, unverified, incomplete, undoBlocked })}
                      </span>
                    </div>
                    <span className="text-[11px] text-gt-slate shrink-0">
                      {new Date(ev.timestamp_utc).toLocaleTimeString([], {
                        hour: "2-digit",
                        minute: "2-digit",
                        second: "2-digit",
                      })}
                    </span>
                  </div>
                );
              })}
            </div>
          );
        })()}

          {showRawLog && (
            <pre
              data-testid="raw-log-panel"
              className="p-3 rounded-md bg-gt-canvas border border-gt-border font-mono text-[11px] text-gt-slate max-h-56 overflow-auto"
            >
              {currentEvents.map((ev) => JSON.stringify(ev)).join("\n")}
            </pre>
          )}
        </section>
      </div>

      {/* Bottom Action Bar */}
      <div
        data-testid="step4-footer-bar"
        className="mt-auto sticky bottom-0 bg-gt-canvas/95 backdrop-blur-sm border-t border-gt-border py-4 z-10 flex flex-col gap-2.5"
      >
        {actionError && (
          <FooterErrorBanner
            testId="step4-footer-error"
            message={actionError.summary}
            technicalDetail={actionError.technical}
          />
        )}
        <div className="flex flex-wrap items-center justify-between gap-4">
          <button
            type="button"
            onClick={onBack}
            data-testid="step4-back-btn"
            className="px-4 py-2 rounded-md border border-gt-border bg-white text-sm font-medium text-gt-ink hover:bg-gt-canvas inline-flex items-center gap-1.5"
          >
            <ArrowLeft className="w-4 h-4" strokeWidth={1.5} />
            <span>Back</span>
          </button>

          <div className="flex flex-wrap items-center gap-3">
          {targetProtocol === "file_export" && (
            <button
              type="button"
              disabled={downloadingFile}
              onClick={() => void handleDownloadCleanedFile()}
              data-testid="download-cleaned-file-btn"
              className="px-4 py-2 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold inline-flex items-center gap-1.5 disabled:opacity-50"
            >
              <FileSpreadsheet className="w-4 h-4" strokeWidth={1.5} />
              <span>
                {downloadingFile ? "Preparing file..." : "Download Cleaned File"}
              </span>
            </button>
          )}

          {certData && (
            <div className="inline-flex items-center rounded-md border border-gt-border bg-white overflow-hidden">
              <button
                type="button"
                onClick={() => setReportModalOpen(true)}
                data-testid="view-report-btn"
                className="px-3.5 py-2 text-xs font-semibold text-gt-purple hover:bg-gt-canvas inline-flex items-center gap-1.5 border-r border-gt-border"
              >
                <Eye className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>View Report</span>
              </button>
              <button
                type="button"
                disabled={downloadingPdf}
                onClick={() => void handleDownloadReportPdf()}
                data-testid="download-report-pdf-btn"
                className="px-3.5 py-2 text-xs font-semibold text-gt-ink hover:bg-gt-canvas inline-flex items-center gap-1.5 border-r border-gt-border disabled:opacity-50"
              >
                <Download className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
                <span>{downloadingPdf ? "Preparing PDF..." : "Download Report (PDF)"}</span>
              </button>
              <button
                type="button"
                onClick={() => handleDownloadReportJson()}
                data-testid="download-report-json-btn"
                className="px-3 py-2 text-xs font-medium text-gt-slate hover:bg-gt-canvas"
              >
                JSON
              </button>
            </div>
          )}

          {targetProtocol === "file_export" ? (
            <div className="pl-2 border-l border-gt-border">
              <button
                type="button"
                onClick={() => (onStartNewTransfer ? onStartNewTransfer() : onBack())}
                data-testid="start-new-transfer-btn"
                className="px-4 py-2 rounded-md border border-gt-purple text-gt-purple hover:bg-gt-canvas text-xs font-semibold inline-flex items-center gap-1.5"
              >
                <RotateCcw className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Start New Transfer</span>
              </button>
            </div>
          ) : (
            <div className="pl-2 border-l border-gt-border">
              <button
                type="button"
                disabled={
                  undoing ||
                  Boolean(blocker) ||
                  runSummary?.state === "ROLLED_BACK" ||
                  (rollbackPre?.applied_wal_count ?? 0) === 0
                }
                onClick={() => void handleOpenUndoModal()}
                data-testid="undo-transfer-btn"
                className="px-4 py-2 rounded-md border border-gt-coral text-gt-coral hover:bg-red-50 text-xs font-semibold inline-flex items-center gap-1.5 disabled:opacity-40 disabled:cursor-not-allowed"
              >
                <RotateCcw className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>{blocker ? "Undo unavailable" : rollbackError ? "Retry Undo" : "Undo Transfer"}</span>
              </button>
            </div>
          )}
          </div>
        </div>
      </div>

      {/* Inline Sandboxed Report Preview Modal */}
      {reportModalOpen && certData?.html && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Final migration report preview"
          data-testid="report-preview-modal"
          className="fixed inset-0 z-50 bg-gt-purpleDark/50 flex items-center justify-center p-4"
        >
          <div className="bg-white border border-gt-border rounded-lg max-w-5xl w-full max-h-[calc(100vh-2rem)] flex flex-col p-5 space-y-3 overflow-hidden">
            <div className="flex items-center justify-between shrink-0">
              <h3 className="text-base font-semibold text-gt-ink">Final Migration Report</h3>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  disabled={downloadingPdf}
                  onClick={() => void handleDownloadReportPdf()}
                  data-testid="modal-download-pdf-btn"
                  className="px-3 py-1.5 rounded-md border border-gt-border text-xs font-medium text-gt-ink hover:bg-gt-canvas inline-flex items-center gap-1.5 disabled:opacity-50"
                >
                  <Download className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
                  <span>{downloadingPdf ? "Preparing PDF..." : "Download PDF"}</span>
                </button>
                <button
                  type="button"
                  onClick={() => setReportModalOpen(false)}
                  aria-label="Close report preview"
                  data-testid="close-report-modal-btn"
                  className="p-1.5 rounded-md border border-gt-border text-gt-slate hover:text-gt-ink hover:bg-gt-canvas"
                >
                  <X className="w-4 h-4" strokeWidth={1.5} />
                </button>
              </div>
            </div>
            <iframe
              title="Final Migration Report"
              data-testid="report-preview-iframe"
              srcDoc={certData.html}
              sandbox=""
              className="w-full h-[65vh] min-h-[320px] flex-1 rounded-md border border-gt-border bg-white"
            />
          </div>
        </div>
      )}

      {/* Undo Transfer Confirmation Dialog */}
      {undoModalOpen && rollbackPre && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Confirm undo transfer"
          data-testid="undo-transfer-modal"
          className="fixed inset-0 z-50 bg-gt-purpleDark/50 flex items-center justify-center p-4"
        >
          <div className="bg-white border border-gt-border rounded-lg max-w-md w-full max-h-[calc(100vh-2rem)] overflow-y-auto p-6 space-y-4">
            <h3 className="text-base font-semibold text-gt-ink">Undo this transfer?</h3>
            <p className="text-sm text-gt-slate">
              This will safely remove {rollbackPre.applied_wal_count} transferred record
              {rollbackPre.applied_wal_count === 1 ? "" : "s"} from your destination in reverse
              dependency order.
            </p>

            {rollbackPre.sequence_gap_warnings.length > 0 && (
              <div
                data-testid="undo-sequence-note"
                className="p-3 rounded-md border border-gt-amber bg-amber-50/70 text-xs text-gt-ink space-y-1.5"
              >
                <p>
                  Destination tables that use auto-numbered IDs will keep their numbering gaps
                  after removing these records. Future inserts will receive the next unused number
                  instead of reusing removed IDs.
                </p>
                <button
                  type="button"
                  onClick={() => setShowUndoTech((v) => !v)}
                  data-testid="toggle-undo-tech-btn"
                  className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink"
                >
                  {showUndoTech ? (
                    <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                  ) : (
                    <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                  )}
                  <span>Show technical details</span>
                </button>
                {showUndoTech && (
                  <div className="pt-1 space-y-1 font-mono text-[11px] text-gt-slate">
                    {rollbackPre.sequence_gap_warnings.map((w) => (
                      <div key={w}>{w}</div>
                    ))}
                  </div>
                )}
              </div>
            )}

            {rollbackPre.requires_sequence_confirmation && (
              <label
                htmlFor="ack-seq-gap-checkbox"
                className="flex items-start gap-2 text-xs text-gt-ink cursor-pointer"
              >
                <input
                  id="ack-seq-gap-checkbox"
                  type="checkbox"
                  checked={ackSeqGap}
                  onChange={(e) => setAckSeqGap(e.target.checked)}
                  data-testid="ack-seq-gap-checkbox"
                />
                <span>
                  I understand that destination auto-number sequences may keep a numbering gap
                  after undoing these records.
                </span>
              </label>
            )}

            <div className="flex justify-end gap-2 pt-2">
              <button
                type="button"
                onClick={() => setUndoModalOpen(false)}
                className="px-4 py-2 rounded-md border border-gt-border text-xs font-medium text-gt-ink"
              >
                Keep Transfer
              </button>
              <button
                type="button"
                disabled={undoing || !ackSeqGap}
                onClick={() => void handleConfirmUndo()}
                data-testid="confirm-undo-btn"
                className="px-4 py-2 rounded-md bg-gt-coral text-white text-xs font-semibold disabled:opacity-40"
              >
                {undoing ? "Undoing..." : "Yes, Undo Transfer"}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
