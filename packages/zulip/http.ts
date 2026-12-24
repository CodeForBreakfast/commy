import { messageOf } from '@commy/core/messageOf'
import { NonNegativeFiniteSchema } from '@commy/core/ports'
import { Data, Duration, Effect, Equal, Option, Result, Schema, String as Str } from 'effect'
import { Base64 } from 'effect/encoding'
import { HttpBody, HttpClient, HttpClientRequest } from 'effect/http'
import { makeRateLimitPacer, type RateLimitOutlasted } from './rate-limit.ts'

const decodeUrl = Schema.decodeUnknownOption(Schema.URLFromString)

/**
 * Validate as an http(s) URL while keeping the value a verbatim string:
 * `requiredBrand` (bootstrap) and the `ZulipHttp` constructor both consume
 * a `string`, and round-tripping through `Schema.URLFromString`'s `URL` output
 * would canonicalise the realm URL (e.g. append a trailing slash).
 * `Schema.URLFromString` does the parse — no hand-rolled `new URL` try/catch —
 * and the protocol check rides on its decoded `URL`.
 */
export const realmUrlSchema = Schema.String.check(
  Schema.makeFilter(
    (value) =>
      Option.exists(
        decodeUrl(value),
        (url) => url.protocol === 'http:' || url.protocol === 'https:',
      ),
    { message: 'realmUrl must be a non-empty http(s) URL' },
  ),
).pipe(Schema.brand('RealmUrl'))

export const botEmailSchema = Schema.String.check(
  Schema.isMinLength(3),
  Schema.isPattern(/^[^\s@]+@[^\s@]+$/, {
    message: 'botEmail must look like an email address',
  }),
).pipe(Schema.brand('BotEmail'))

export const apiKeySchema = Schema.NonEmptyString.pipe(Schema.brand('ApiKey'))

export type RealmUrl = typeof realmUrlSchema.Type
export type BotEmail = typeof botEmailSchema.Type
export type ApiKey = typeof apiKeySchema.Type

export const RealmUrl = (raw: string): Effect.Effect<RealmUrl, Schema.SchemaError> =>
  Schema.decodeEffect(realmUrlSchema)(raw)

export const BotEmail = (raw: string): Effect.Effect<BotEmail, Schema.SchemaError> =>
  Schema.decodeEffect(botEmailSchema)(raw)

export const ApiKey = (raw: string): Effect.Effect<ApiKey, Schema.SchemaError> =>
  Schema.decodeEffect(apiKeySchema)(raw)

export type ZulipHttpConfig = {
  readonly realmUrl: RealmUrl
  readonly email: BotEmail
  readonly apiKey: ApiKey
  /**
   * Override the Host header on outgoing requests. Required when the
   * realmUrl is the cluster-internal service URL but the chart's nginx
   * is configured for the public vhost — otherwise nginx returns 400
   * Bad Request. Workstation callers reaching the realm by its public
   * URL get the right Host for free and should leave this unset.
   */
  readonly hostHeader?: string
}

/**
 * Tagged so Effect callers can discriminate it with `Effect.catchTag('ZulipApiError', ...)`.
 * `retryAfter` is the seconds the realm asked us to wait before retrying —
 * surfaced on rate-limit responses (status 429, code RATE_LIMIT_HIT) where
 * Zulip includes a top-level `retry-after` float in the error envelope;
 * undefined for non-rate-limit errors.
 * `cause` carries the underlying transport failure (`effect/http`'s
 * `HttpClientError`) when the error originates below the
 * Zulip envelope layer, so the DNS/socket context Effect's runtime
 * preserves isn't dropped at the seam; undefined for envelope-derived errors.
 */
export class ZulipApiError extends Data.TaggedError('ZulipApiError')<{
  readonly message: string
  readonly status: number
  readonly code: string | undefined
  readonly retryAfter: number | undefined
  readonly cause?: unknown
}> {}

const envelopeSchema = Schema.Struct({
  result: Schema.optional(Schema.Literals(['success', 'error'])),
  msg: Schema.optional(Schema.String),
  code: Schema.optional(Schema.String),
  'retry-after': Schema.optional(NonNegativeFiniteSchema),
})

type Envelope = typeof envelopeSchema.Type

const decodeEnvelope = Schema.decodeUnknownOption(Schema.fromJsonString(envelopeSchema))

export type ZulipParamValue = string | number | boolean
export type ZulipParams = Readonly<Record<string, ZulipParamValue>>

const decodeUriComponent = Schema.decodeUnknownOption(Schema.StringFromUriComponent)

const isPlainSegment = (segment: string): boolean =>
  Option.exists(decodeUriComponent(segment), (name) => !/[/\\]/.test(name))

const decodePath = (path: string): Option.Option<string> => decodeUriComponent(path)

// The HTTP client resolves dot segments, their percent-encoded forms and
// backslashes before it sends a request, so a path it would rewrite can land
// outside /user_uploads/ while still starting with it.
const isPlainPath = (raw: string): boolean => {
  const written = decodePath(raw)
  const sent = Option.fromNullishOr(URL.parse(raw, 'http://realm.invalid')).pipe(
    Option.flatMap((url) => decodePath(url.pathname)),
  )
  return (
    Option.isSome(written) && Equal.equals(written, sent) && raw.split('/').every(isPlainSegment)
  )
}

export const UserUploadPathSchema = Schema.NonEmptyString.check(
  Schema.isPattern(/^\/user_uploads\//),
  Schema.makeFilter(isPlainPath, { message: 'a plain path under /user_uploads/' }),
).pipe(Schema.brand('UserUploadPath'))

/**
 * Realm-relative `/user_uploads/...` path to an uploaded file. The brand
 * carries the invariant "this path was checked to be a user-upload path";
 * a bare string from any source cannot stand in for one. Minted at the two
 * boundaries that produce or accept such a path — `uploadRaw`'s response
 * parse and the `download_file` tool's input — so passing an arbitrary
 * string where an upload path is expected is unrepresentable. Lives in the
 * Zulip adapter (not core/ports) because `/user_uploads/` is a Zulip URL
 * convention, not a port-level concept.
 */
export type UserUploadPath = typeof UserUploadPathSchema.Type

export const decodeUserUploadPath = (
  raw: unknown,
): Effect.Effect<UserUploadPath, Schema.SchemaError> =>
  Schema.decodeUnknownEffect(UserUploadPathSchema)(raw)

/**
 * Synchronous decoder for test fixtures — sibling of
 * `decodeUserUploadPath`. A malformed literal in test setup is a
 * programmer error, so `decodeSync`'s throw is the legitimate fatal
 * case. Production code uses `decodeUserUploadPath`, never this.
 */
export const decodeUserUploadPathSync = (raw: string): UserUploadPath =>
  Schema.decodeSync(UserUploadPathSchema)(raw)

export interface RawDownload {
  readonly data: Uint8Array
  readonly contentType: string
}

export interface UploadResult {
  /** Realm-relative `/user_uploads/...` path the file is reachable at. */
  readonly url: UserUploadPath
  /** Filename the realm stored the upload under (may be sanitised). */
  readonly filename: string
}

const uploadResponseSchema = Schema.Struct({
  url: Schema.String,
  filename: Schema.String,
})

const decodeUploadResponse = Schema.decodeUnknownEffect(Schema.fromJsonString(uploadResponseSchema))

const secondsText = (seconds: number): string => `${Math.ceil(seconds * 10) / 10}s`

const rateLimitExhausted = ({ lastRefusal: err, waited }: RateLimitOutlasted): ZulipApiError =>
  new ZulipApiError({
    message:
      `rate-limited: the realm had not admitted this call after commy waited ` +
      `${Math.round(Duration.toSeconds(waited))}s for it. ` +
      (err.retryAfter === undefined
        ? 'The realm did not say how long to wait. '
        : `Try again in ${secondsText(err.retryAfter)}. `) +
      `(${err.message})`,
    status: err.status,
    code: err.code,
    retryAfter: err.retryAfter,
  })

const parseEnvelope = (text: string): Option.Option<Envelope> => {
  if (Str.isEmpty(text)) return Option.none()
  return decodeEnvelope(text)
}

const classifyEnvelope = (
  text: string,
  status: number,
  url: string,
): Result.Result<string, ZulipApiError> => {
  const outOfRange = status < 200 || status >= 300
  return Option.match(parseEnvelope(text), {
    onNone: () =>
      Result.fail(
        new ZulipApiError({
          message: outOfRange
            ? text.length > 0
              ? text
              : `HTTP ${status}`
            : `non-JSON response from ${url}`,
          status,
          code: undefined,
          retryAfter: undefined,
        }),
      ),
    onSome: (env) =>
      env.result === 'error' || outOfRange
        ? Result.fail(
            new ZulipApiError({
              message: env.result === 'error' ? (env.msg ?? `HTTP ${status}`) : (env.msg ?? text),
              status,
              code: env.code,
              retryAfter: env['retry-after'],
            }),
          )
        : Result.succeed(text),
  })
}

/**
 * Whether the realm refused the request's credential itself, as opposed to
 * refusing the request. Zulip answers an invalidated or deactivated bot key
 * with 401 and no other request failure.
 */
export const isCredentialRejected = (err: ZulipApiError): boolean => err.status === 401

/** Whether the realm refused the caller access to what it asked for. */
export const isAccessRefused = (err: ZulipApiError): boolean => err.status === 403

/**
 * Whether the realm refused the request with its general-purpose refusal. Zulip
 * uses it for a message or a user that does not exist, among much else, and
 * says which only in `message`.
 */
export const isBadRequest = (err: ZulipApiError): boolean =>
  err.status === 400 && err.code === 'BAD_REQUEST'

/**
 * Read a message by id, or None when the realm has no such message to show the
 * caller. Zulip refuses the id of a deleted message, and of one the caller may
 * not read, with its general-purpose refusal.
 */
export const noneWhenNoSuchMessage = <A, R>(
  read: Effect.Effect<A, ZulipApiError | Schema.SchemaError, R>,
): Effect.Effect<Option.Option<A>, ZulipApiError | Schema.SchemaError, R> =>
  read.pipe(
    Effect.asSome,
    Effect.catchIf(
      (e) => e._tag === 'ZulipApiError' && isBadRequest(e),
      () => Effect.succeedNone,
    ),
  )

/** Whether the realm no longer holds the event queue it was asked about. */
export const isQueueGone = (err: ZulipApiError): boolean => err.code === 'BAD_EVENT_QUEUE_ID'

const TRANSPORT_FAILURE_STATUS = 0

/**
 * Whether the realm may answer if asked again: it could not be reached, it
 * asked us to wait, or the proxy in front of it reported it down. Any other
 * status is the realm refusing, which asking again will not change.
 */
export const isTransientZulipError = (err: ZulipApiError): boolean =>
  err.status === TRANSPORT_FAILURE_STATUS ||
  err.status === 429 ||
  err.status === 502 ||
  err.status === 503 ||
  err.status === 504

/**
 * Wrap any non-ZulipApiError transport failure (`effect/http`'s
 * `HttpClientError`) in a ZulipApiError so the rest of
 * the pipeline only sees a single typed failure mode.
 */
const transportError = (url: string, cause: unknown): ZulipApiError =>
  new ZulipApiError({
    message: messageOf(cause, `transport failure for ${url}`),
    status: TRANSPORT_FAILURE_STATUS,
    code: undefined,
    retryAfter: undefined,
    cause,
  })

/**
 * The Zulip HTTP request surface. A closure-based record of Effect-returning
 * verbs — not a class. Construction goes through
 * {@link makeZulipHttp}, which reads `HttpClient` from context, so the
 * dependency lands in the requirements channel rather than as a held field.
 */
export interface ZulipHttp {
  get<A>(
    path: string,
    schema: Schema.Decoder<A>,
    params?: ZulipParams,
  ): Effect.Effect<A, ZulipApiError | Schema.SchemaError>
  post<A>(
    path: string,
    schema: Schema.Decoder<A>,
    body: ZulipParams,
  ): Effect.Effect<A, ZulipApiError | Schema.SchemaError>
  patch<A>(
    path: string,
    schema: Schema.Decoder<A>,
    body: ZulipParams,
  ): Effect.Effect<A, ZulipApiError | Schema.SchemaError>
  delete<A>(
    path: string,
    schema: Schema.Decoder<A>,
    body?: ZulipParams,
  ): Effect.Effect<A, ZulipApiError | Schema.SchemaError>
  downloadRaw(realmPath: string): Effect.Effect<RawDownload, ZulipApiError>
  uploadRaw(
    filename: string,
    data: Uint8Array,
  ): Effect.Effect<UploadResult, ZulipApiError | Schema.SchemaError>
}

/**
 * Construct a `ZulipHttp` for one credential set. `HttpClient` is read from
 * context (`yield* HttpClient.HttpClient`) so it lands in the requirements
 * channel and is provided once at the application edge — no per-call platform
 * layer, no injected client field. The realm base URL and Basic-
 * auth header are derived once and captured in the returned closure.
 *
 * Every request pins `Accept-Language: en`. Zulip translates its error strings
 * per request locale, and for a bot request — no session, no cookie — that
 * header is what decides it (verified against a live realm). The adapter
 * discriminates Zulip's edit refusals by matching English substrings, because
 * Zulip gives those walls no distinguishing error code; pinning the locale here
 * is what keeps that match deterministic on a non-English realm.
 */
export const makeZulipHttp = (
  config: ZulipHttpConfig,
): Effect.Effect<ZulipHttp, never, HttpClient.HttpClient> =>
  Effect.gen(function* () {
    const realmRoot = config.realmUrl.replace(/\/+$/, '')
    const base = `${realmRoot}/api/v1`
    const authHeader = `Basic ${Base64.encode(`${config.email}:${config.apiKey}`)}`
    const hostHeader = config.hostHeader

    const httpClient = (yield* HttpClient.HttpClient).pipe(
      HttpClient.mapRequest(
        HttpClientRequest.setHeaders({
          authorization: authHeader,
          'accept-language': 'en',
          ...(hostHeader === undefined ? {} : { host: hostHeader }),
        }),
      ),
    )

    // A path that doesn't start with '/' is a programmer error (every call
    // site passes an internal literal). Surface it as a defect in the Effect
    // channel rather than a synchronous throw from an Effect-returning verb.
    const resolvePath = (path: string): Effect.Effect<string> =>
      path.startsWith('/')
        ? Effect.succeed(base + path)
        : Effect.die(
            new TypeError(`ZulipHttp path must start with '/' — received: ${JSON.stringify(path)}`),
          )

    const paced = yield* makeRateLimitPacer
    const whenAdmitted = <A>(send: Effect.Effect<A, ZulipApiError>) =>
      paced(send).pipe(
        Effect.catchTag('RateLimitOutlasted', (outlasted) =>
          Effect.fail(rateLimitExhausted(outlasted)),
        ),
      )

    // Single request attempt — read the response body as text, then decide
    // whether it's a ZulipApiError.
    const attempt = (
      url: string,
      request: HttpClientRequest.HttpClientRequest,
    ): Effect.Effect<string, ZulipApiError> =>
      httpClient.execute(request).pipe(
        Effect.flatMap((response) =>
          response.text.pipe(
            Effect.mapError((cause) => transportError(url, cause)),
            Effect.flatMap((text) =>
              Effect.fromResult(classifyEnvelope(text, response.status, url)),
            ),
          ),
        ),
        Effect.catchTag('HttpClientError', (cause) => Effect.fail(transportError(url, cause))),
      )

    const sendWithRetry = (
      url: string,
      request: HttpClientRequest.HttpClientRequest,
    ): Effect.Effect<string, ZulipApiError> => whenAdmitted(attempt(url, request))

    // Single download attempt. A success body is raw bytes, so only a refusal
    // is read as text, to pick up the realm's retry-after.
    const attemptDownload = (
      realmPath: string,
      url: string,
      request: HttpClientRequest.HttpClientRequest,
    ): Effect.Effect<RawDownload, ZulipApiError> =>
      httpClient.execute(request).pipe(
        Effect.flatMap((response) => {
          if (response.status < 200 || response.status >= 300) {
            return response.text.pipe(
              Effect.mapError((cause) => transportError(url, cause)),
              Effect.flatMap((text) =>
                Effect.fail(
                  new ZulipApiError({
                    message: `download ${realmPath}: HTTP ${response.status}`,
                    status: response.status,
                    code: undefined,
                    retryAfter: parseEnvelope(text).pipe(
                      Option.flatMap((env) => Option.fromNullishOr(env['retry-after'])),
                      Option.getOrUndefined,
                    ),
                  }),
                ),
              ),
            )
          }
          return response.arrayBuffer.pipe(
            Effect.map(
              (buf): RawDownload => ({
                data: new Uint8Array(buf),
                contentType: response.headers['content-type'] ?? 'application/octet-stream',
              }),
            ),
            Effect.mapError((cause) => transportError(url, cause)),
          )
        }),
        Effect.catchTag('HttpClientError', (cause) => Effect.fail(transportError(url, cause))),
      )

    const sendJson = <A>(
      url: string,
      request: HttpClientRequest.HttpClientRequest,
      schema: Schema.Decoder<A>,
    ): Effect.Effect<A, ZulipApiError | Schema.SchemaError> => {
      const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(schema))
      return sendWithRetry(url, request).pipe(Effect.flatMap(decode))
    }

    return {
      get: (path, schema, params) =>
        resolvePath(path).pipe(
          Effect.flatMap((url) => {
            const request =
              params === undefined
                ? HttpClientRequest.get(url)
                : HttpClientRequest.get(url).pipe(HttpClientRequest.setUrlParams(params))
            const diagnosticUrl = HttpClientRequest.toUrl(request).pipe(
              Option.map((u) => u.toString()),
              Option.getOrElse(() => url),
            )
            return sendJson(diagnosticUrl, request, schema)
          }),
        ),
      post: (path, schema, body) =>
        resolvePath(path).pipe(
          Effect.flatMap((url) =>
            sendJson(
              url,
              HttpClientRequest.post(url).pipe(HttpClientRequest.bodyUrlParams(body)),
              schema,
            ),
          ),
        ),
      patch: (path, schema, body) =>
        resolvePath(path).pipe(
          Effect.flatMap((url) =>
            sendJson(
              url,
              HttpClientRequest.patch(url).pipe(HttpClientRequest.bodyUrlParams(body)),
              schema,
            ),
          ),
        ),
      delete: (path, schema, body) =>
        resolvePath(path).pipe(
          Effect.flatMap((url) =>
            sendJson(
              url,
              body === undefined
                ? HttpClientRequest.delete(url)
                : HttpClientRequest.delete(url).pipe(HttpClientRequest.bodyUrlParams(body)),
              schema,
            ),
          ),
        ),
      downloadRaw: (realmPath) =>
        realmPath.startsWith('/')
          ? ((): Effect.Effect<RawDownload, ZulipApiError> => {
              const url = realmRoot + realmPath
              const request = HttpClientRequest.get(url)
              return whenAdmitted(attemptDownload(realmPath, url, request))
            })()
          : Effect.die(
              new TypeError(
                `ZulipHttp realmPath must start with '/' — received: ${JSON.stringify(realmPath)}`,
              ),
            ),
      uploadRaw: (filename, data) =>
        resolvePath('/user_uploads').pipe(
          Effect.flatMap((url) => {
            const form = new FormData()
            form.append('file', new Blob([data]), filename)
            const request = HttpClientRequest.post(url, { body: HttpBody.formData(form) })
            const decode = (
              envText: string,
            ): Effect.Effect<UploadResult, ZulipApiError | Schema.SchemaError> =>
              decodeUploadResponse(envText).pipe(
                Effect.flatMap((parsed) =>
                  decodeUserUploadPath(parsed.url).pipe(
                    Effect.map(
                      (uploadUrl): UploadResult => ({ url: uploadUrl, filename: parsed.filename }),
                    ),
                  ),
                ),
              )
            return sendWithRetry(url, request).pipe(Effect.flatMap(decode))
          }),
        ),
    }
  })
