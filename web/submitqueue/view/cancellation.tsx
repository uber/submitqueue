"use client";

import { createContext, useContext, useRef, useState, type ReactNode } from "react";
import { Block } from "baseui/block";
import { Button, KIND, SIZE } from "baseui/button";
import { HeadingXSmall, ParagraphSmall } from "baseui/typography";
import { canRequestCancellation } from "../core/cancellation.js";
import type { RequestCancellation, RequestCancellationResult } from "../entity/cancellation.js";
import type { RequestSummaryModel } from "../entity/request.js";
import { useWebApp } from "./web-app.js";

const CancellationContext = createContext<RequestCancellation | null>(null);

/** A host supplies its authenticated, CSRF-protected mutation transport. */
export function RequestCancellationProvider({ requestCancellation, children }: {
  requestCancellation: RequestCancellation;
  children: ReactNode;
}) {
  return <CancellationContext.Provider value={requestCancellation}>{children}</CancellationContext.Provider>;
}

const resultMessages: Record<RequestCancellationResult["kind"], string> = {
  requested: "Cancellation requested, not confirmed. Work may still land. Check status for the actual outcome.",
  unconfirmed: "Cancellation delivery is not confirmed. Intent may already be recorded even though the call failed. Check status before deciding whether to reload and request again.",
  "not-active": "This request is no longer eligible for cancellation. Check status for the current outcome.",
  invalid: "The cancellation target was rejected. No cancellation was sent. Reload this request before trying again.",
  "not-found": "The queue or request was not found. No cancellation was sent.",
  unavailable: "The request could not be checked. No cancellation was sent. Reload this page before trying again.",
};

const terminalMessages: Readonly<Record<string, string>> = {
  cancelled: "Cancellation is confirmed by the recorded request status.",
  landed: "The request landed. The cancellation request did not stop it.",
  error: "The request ended in error, not cancellation.",
};

/** Confirmation and feedback stay separate from the authoritative request status. */
export function RequestCancellationControl({ request, current }: { request: RequestSummaryModel; current: boolean }) {
  const cancel = useContext(CancellationContext);
  const app = useWebApp();
  const inFlight = useRef(false);
  const [confirming, setConfirming] = useState(false);
  const [pending, setPending] = useState(false);
  const [result, setResult] = useState<RequestCancellationResult | null>(null);
  const [checking, setChecking] = useState(false);
  const [checkFailed, setCheckFailed] = useState(false);

  if (!cancel || (!result && !pending && !canRequestCancellation(request.status))) return null;

  async function sendCancellationRequest() {
    if (!cancel || inFlight.current || result || !current || !canRequestCancellation(request.status)) return;
    inFlight.current = true;
    setPending(true);
    setConfirming(false);
    try {
      setResult(await cancel({ queue: request.queue, sqid: request.sqid }));
    } catch {
      // A lost HTTP response cannot prove that the gateway did not receive the call.
      setResult({ kind: "unconfirmed" });
    } finally {
      setPending(false);
    }
  }

  async function refreshRequestStatus() {
    if (!app || checking) return;
    setChecking(true);
    setCheckFailed(false);
    try {
      await app.refresh();
    } catch {
      setCheckFailed(true);
    } finally {
      setChecking(false);
    }
  }

  return <Block as="section" aria-label="Request cancellation" marginBottom="scale700">
    <HeadingXSmall as="h2" marginTop="0">Request cancellation</HeadingXSmall>
    {request.status === "cancelling" && !result ? <ParagraphSmall>Cancellation intent is already recorded, but the outcome is not confirmed. If delivery failed, you can explicitly request it again.</ParagraphSmall> : null}
    {result ? <>
      <ParagraphSmall role="status">{(current && terminalMessages[request.status]) || resultMessages[result.kind]} The status shown above is the recorded request status.</ParagraphSmall>
      {app ? <Button kind={KIND.secondary} size={SIZE.compact} isLoading={checking} onClick={() => void refreshRequestStatus()}>Check status</Button> : null}
      {checkFailed ? <ParagraphSmall role="alert">Status could not be refreshed. The last shown status may be out of date.</ParagraphSmall> : null}
    </> : pending ? <ParagraphSmall role="status">Sending cancellation request… The outcome is not yet known.</ParagraphSmall> :
      confirming ? <Block as="div" aria-label="Confirm cancellation">
        <ParagraphSmall>Request cancellation for <strong>{request.sqid}</strong> in <strong>{request.queue}</strong>?</ParagraphSmall>
        <ParagraphSmall>This may cancel the entire batch, including other requests. Batch membership can change before cancellation is processed.</ParagraphSmall>
        <ParagraphSmall>Cancellation is best-effort, not immediate or guaranteed. A queue freeze can delay it, external CI may continue, and work may still land before cancellation takes effect.</ParagraphSmall>
        <Block display="flex" flexWrap gridGap="scale500">
          <Button kind={KIND.secondary} size={SIZE.compact} autoFocus onClick={() => setConfirming(false)}>Keep request</Button>
          <Button size={SIZE.compact} disabled={!current} onClick={() => void sendCancellationRequest()}>Confirm cancellation request</Button>
        </Block>
      </Block> :
        <Button kind={KIND.secondary} size={SIZE.compact} disabled={!current} onClick={() => setConfirming(true)}>{request.status === "cancelling" ? "Request cancellation again" : "Request cancellation"}</Button>}
    {!current && !result ? <ParagraphSmall>Refresh the request successfully before requesting cancellation.</ParagraphSmall> : null}
  </Block>;
}
