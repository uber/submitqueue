import type { RequestSummaryModel } from "../entity/index.js";
import { WebPaths } from "./paths.js";

export interface ChangeReference {
  scheme: "github" | "phab" | "git";
  host: string;
  repository: string;
  review: string;
  /** Shareable path for the provider-scoped review; includes the commit for Git. */
  reviewPath: string;
  /** Pure provider-derived review identity; a Git commit keeps its exact original URI. */
  reviewUri: string;
  version: string | null;
  uri: string | null;
}

function encodeUriSegment(value: string): string {
  return encodeURIComponent(value)
    .replace(/[!'()*]/gu, character => `%${character.charCodeAt(0).toString(16).toUpperCase()}`)
    .replace(/%(24|26|2B|3A|3D|40)/gu, encoded => String.fromCharCode(Number.parseInt(encoded.slice(1), 16)));
}

function decodeCanonicalUriSegment(value: string): string | null {
  if (Array.from(value).some(character => character.charCodeAt(0) > 127) ||
    /%(?![a-f0-9]{2})/iu.test(value)) {
    return null;
  }
  const byteString = value.replace(/%([a-f0-9]{2})/giu, (_, hex: string) =>
    String.fromCharCode(Number.parseInt(hex, 16)));
  const decoded = new TextDecoder("utf-8", { ignoreBOM: true }).decode(
    Uint8Array.from(byteString, character => character.charCodeAt(0)),
  );
  return encodeUriSegment(decoded) === value ? decoded : null;
}

export function parseChangePath(parts: readonly string[]): ChangeReference | null {
  const [scheme, host, ...path] = parts;
  if ((scheme !== "github" && scheme !== "phab" && scheme !== "git") || !host ||
    host !== host.toLowerCase() || !/^[a-z0-9.-]+(?::[0-9]+)?$/u.test(host) ||
    host === "." || host === ".." ||
    path.some((value, index) => !value || value === "." || value === ".." || value.includes("#") ||
      (value.includes("?") && !(scheme === "git" && index === path.length - 1)) ||
      Array.from(value).some(character => character.charCodeAt(0) < 32 || character.charCodeAt(0) === 127))) {
    return null;
  }
  let repository: string;
  let review: string;
  let version: string | null;
  let reviewParts: string[];
  let gitQuery = "";
  if (scheme === "git") {
    // A ref is not a review. Commit-only providers keep the entire original Change URI.
    const commitPart = path.at(-1) ?? "";
    const separator = commitPart.indexOf("?");
    version = separator < 0 ? commitPart : commitPart.slice(0, separator);
    gitQuery = separator < 0 ? "" : commitPart.slice(separator);
    const refIndex = path.length - 2;
    const ref = path[refIndex];
    if (!/^[a-f0-9]{40}$/u.test(version) || refIndex < 1 || !ref?.startsWith("refs/") || ref === "refs/" ||
      path.slice(0, refIndex).some(value => value.includes("/"))) {
      return null;
    }
    repository = path.slice(0, refIndex).join("/");
    review = ref;
    reviewParts = path.slice(0, refIndex + 1);
  } else if (scheme === "github") {
    if (path.some(value => value.includes("/"))) {
      return null;
    }
    const separator = path.lastIndexOf("pull");
    if (separator < 2 || (path.length !== separator + 2 && path.length !== separator + 3) ||
      !/^[1-9][0-9]*$/u.test(path[separator + 1] ?? "")) {
      return null;
    }
    repository = path.slice(0, separator).join("/");
    review = `PR #${path[separator + 1]}`;
    version = path[separator + 2] ?? null;
    if (version !== null && !/^[a-f0-9]{40}$/u.test(version)) {
      return null;
    }
    reviewParts = path.slice(0, separator + 2);
  } else {
    if ((path.length !== 1 && path.length !== 2) || !/^D[1-9][0-9]*$/u.test(path[0] ?? "") ||
      (path[1] !== undefined && !/^[1-9][0-9]*$/u.test(path[1]))) {
      return null;
    }
    repository = "";
    review = path[0]!;
    version = path[1] ?? null;
    reviewParts = [review];
  }
  const providerPath = [scheme, host, ...reviewParts.map(encodeUriSegment)].join("/");
  const uri = version === null ? null :
    `${scheme}://${host}/${[...reviewParts, version].map(encodeUriSegment).join("/")}${gitQuery}`;
  const reviewUri = scheme === "git" ? uri! : `${scheme}://${host}/${reviewParts.map(encodeUriSegment).join("/")}`;
  // The raw query travels inside the commit's path segment, not the page's query string.
  const reviewPath = scheme === "git" ? `${providerPath}/${encodeURIComponent(`${version}${gitQuery}`)}` : providerPath;
  return { scheme, host, repository, review, reviewPath, reviewUri, version, uri };
}

/** Derives review identity locally; commit-only Git preserves the byte-exact submitted URI. */
export function parseChangeUri(uri: string): ChangeReference | null {
  const match = /^(github|phab|git):\/\/([^/?#]+)\/([^?#]+)(\?[^#]*)?$/u.exec(uri);
  if (!match) {
    return null;
  }
  const path: string[] = [];
  for (const segment of match[3]!.split("/")) {
    const decoded = decodeCanonicalUriSegment(segment);
    if (decoded === null) {
      return null;
    }
    path.push(decoded);
  }
  if (match[1] === "git" && match[4]) {
    path[path.length - 1] += match[4];
  }
  const reference = parseChangePath([match[1]!, match[2]!, ...path]);
  const canonicalUri = match[1] === "git" ? uri : `${match[1]}://${match[2]}/${match[3]}`;
  return reference?.uri === canonicalUri ? reference : null;
}

export function requestChangeLabels(requests: readonly RequestSummaryModel[]): Record<string, string> {
  const labels: Record<string, string> = {};
  for (const uri of requests.flatMap(request => request.changeUris)) {
    const reference = parseChangeUri(uri);
    if (reference?.uri && reference.uri !== uri) {
      labels[uri] = reference.uri;
    }
  }
  return labels;
}

export function changeHref(queue: string, reference: ChangeReference, pinned = false, paths = new WebPaths()): string {
  return `${paths.requests(queue)}/change/${reference.reviewPath}${pinned && reference.scheme !== "git" && reference.version ? `/${reference.version}` : ""}`;
}

export function requestChangeLinks(queue: string, requests: readonly RequestSummaryModel[], paths = new WebPaths()): Record<string, string> {
  const links: Record<string, string> = {};
  for (const uri of requests.flatMap(request => request.changeUris)) {
    const reference = parseChangeUri(uri);
    if (reference) {
      links[uri] = changeHref(queue, reference, false, paths);
    }
  }
  return links;
}

/** A supported source review on an explicitly permitted host, never a submitted outbound URL. */
export function sourceReviewHref(
  reference: Pick<ChangeReference, "scheme" | "host" | "repository" | "review">,
  githubReviewHosts: readonly string[],
): string | null {
  const number = /^PR #([1-9][0-9]*)$/u.exec(reference.review)?.[1];
  const repository = reference.repository.split("/");
  if (reference.scheme !== "github" || !githubReviewHosts.includes(reference.host) ||
    !number || repository.length !== 2 ||
    repository.some(part => !part || part === "." || part === ".." || /[/?#\\]/u.test(part))) {
    return null;
  }
  try {
    const origin = new URL(`https://${reference.host}`);
    if (origin.host !== reference.host || origin.username || origin.password ||
      origin.pathname !== "/" || origin.search || origin.hash) {
      return null;
    }
    return `${origin.origin}/${repository.map(encodeURIComponent).join("/")}/pull/${number}`;
  } catch {
    return null;
  }
}
