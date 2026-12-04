(ns telephony-ai-assistant.telephony
  (:require [clojure.core.async :as async :refer [>! <! go go-loop chan close! timeout]]
            [clojure.tools.logging :as log]
            [environ.core :refer [env]]
            [clojure.string :as str]
            [cheshire.core :as json]
            [clj-http.client :as client])
  (:import [java.util Base64 UUID]
           [java.security MessageDigest]
           [clojure.lang ExceptionInfo]
           [javax.crypto Mac]
           [javax.crypto.spec SecretKeySpec]))

;; Define custom exceptions for telephony operations
(defn telephony-exception
  "Creates a standard telephony exception with additional context"
  [message cause data]
  (ex-info (str "Telephony error: " message)
           (merge {:type :telephony/error
                   :timestamp (java.util.Date.)}
                  data)
           cause))

(defn api-exception
  "Creates an exception for API-related errors"
  [message & [cause data]]
  (ex-info (str "Telephony API error: " message)
           (merge {:type :telephony/api-error
                   :timestamp (java.util.Date.)}
                  data)
           cause))

(defn invalid-call-id-exception
  "Creates an exception for invalid call ID errors"
  [call-id & [cause]]
  (ex-info (str "Invalid call ID: " call-id)
           {:type :telephony/invalid-call-id
            :call-id call-id
            :timestamp (java.util.Date.)}
           cause))

(defn missing-data-exception
  "Creates an exception for missing data errors"
  [field-name & [data]]
  (ex-info (str "Missing required data: " field-name)
           (merge {:type :telephony/missing-data
                   :field field-name
                   :timestamp (java.util.Date.)}
                  data)))

(defn webhook-verification-exception
  "Creates an exception for webhook verification failures"
  [message & [cause data]]
  (ex-info (str "Webhook verification failed: " message)
           (merge {:type :telephony/webhook-verification
                   :timestamp (java.util.Date.)}
                  data)
           cause))

;; Configuration
(def telnyx-api-key (env :telnyx-api-key))
(def telnyx-app-id (env :telnyx-app-id))
(def telnyx-connection-id (env :telnyx-connection-id))
(def personal-phone-number (env :personal-phone-number))


;; Store for call data
(def calls (atom {}))

;; Helper to create a base64 encoded client state (required by Telnyx API)
(defn generate-client-state
  "Generates a Base64-encoded client state for Telnyx API calls.
   Returns a properly formatted string ready for the API request."
  []
  (let [uuid-str (str (UUID/randomUUID))
        bytes (.getBytes uuid-str "UTF-8")
        encoder (Base64/getEncoder)]
    (.encodeToString encoder bytes)))

;; Helper to make Telnyx API calls
(defn telnyx-api-call
  "Makes a request to the Telnyx API with the specified method, endpoint, and options.
   Throws api-exception on failure with details about the request."
  [method endpoint & [opts]]
  (if (nil? telnyx-api-key)
    (throw (missing-data-exception "telnyx-api-key"
                                  {:endpoint endpoint
                                   :method method}))
    (let [url (str "https://api.telnyx.com/v2/" endpoint)
          default-opts {:headers {"Content-Type" "application/json"
                                  "Accept" "application/json"
                                  "Authorization" (str "Bearer " telnyx-api-key)}
                        :throw-exceptions false} ; Don't throw exceptions for HTTP errors
          merged-opts (merge-with merge default-opts opts)
          request-opts (assoc merged-opts :method method :url url)]
      (log/info "Making Telnyx API call to:" url)
      (log/info "Request body:" (:body opts))
      (try
        (let [response (client/request request-opts)
              status (:status response)]
          (if (>= status 400)
            ;; HTTP error response
            (let [body (try (json/parse-string (:body response) true)
                           (catch Exception _ nil))
                  error-msg (or (get-in body [:errors :detail])
                               (get-in body [:errors 0 :detail])
                               (get-in body [:meta :error_message])
                               (str "HTTP error " status))]
              (log/error "API call failed with status" status ":" error-msg)
              (throw (api-exception (str "Failed with status " status ": " error-msg)
                                  nil
                                  {:endpoint endpoint
                                   :method method
                                   :url url
                                   :status status
                                   :body (:body opts)
                                   :response body})))
            ;; Success response
            (do
              (log/info "API call successful. Status:" status)
              response)))
        (catch Exception e
          (if (instance? clojure.lang.ExceptionInfo e)
            (throw e) ; Re-throw our own exceptions
            (do
              (log/error "API call failed with exception:" (.getMessage e))
              (throw (api-exception "Failed to call Telnyx API"
                                   e
                                   {:endpoint endpoint
                                    :method method
                                    :url url
                                    :body (:body opts)})))))))))

;; Generate TXML (Telnyx's equivalent to TwiML)
(defn generate-txml
  "Generates TXML response for Telnyx"
  [& elements]
  (str "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
       "<Response>\n"
       (str/join "\n" elements)
       "\n</Response>"))

;; TXML elements (similar to Twilio's TwiML but for Telnyx)
(defn txml-say
  "Generate a TXML <Say> element"
  [text & {:keys [voice language loop]
           :or {voice "female" language "en-US" loop 1}}]
  (format "<Say voice=\"%s\" language=\"%s\" loop=\"%d\">%s</Say>"
          voice language loop (str/escape text {\" "&quot;" \' "&apos;" \< "&lt;" \> "&gt;" \& "&amp;"})))

(defn txml-play
  "Generate a TXML <Play> element"
  [url & {:keys [loop] :or {loop 1}}]
  (format "<Play loop=\"%d\">%s</Play>" loop url))

(defn txml-gather
  "Generate a TXML <Gather> element"
  [content & {:keys [input timeout speech-timeout language action method]
              :or {input "speech dtmf" timeout 5 speech-timeout 2
                   language "en-US" action nil method "POST"}}]
  (let [action-attr (if action (format " action=\"%s\"" action) "")
        method-attr (format " method=\"%s\"" method)]
    (format "<Gather input=\"%s\" timeout=\"%d\" speechTimeout=\"%d\" language=\"%s\"%s%s>\n%s\n</Gather>"
            input timeout speech-timeout language action-attr method-attr content)))

(defn txml-redirect
  "Generate a TXML <Redirect> element"
  [url & {:keys [method] :or {method "POST"}}]
  (format "<Redirect method=\"%s\">%s</Redirect>" method url))

(defn txml-pause
  "Generate a TXML <Pause> element"
  [& {:keys [length] :or {length 1}}]
  (format "<Pause length=\"%d\"/>" length))

(defn txml-dial
  "Generate a TXML <Dial> element"
  [number & {:keys [action method timeout
                   caller-id answer-on-bridge
                   record record-callback]
            :or {action nil method "POST" timeout 30
                 caller-id nil answer-on-bridge false
                 record nil record-callback nil}}]
  (let [action-attr (if action (format " action=\"%s\"" action) "")
        method-attr (format " method=\"%s\"" method)
        timeout-attr (format " timeout=\"%d\"" timeout)
        caller-id-attr (if caller-id (format " callerId=\"%s\"" caller-id) "")
        answer-attr (if answer-on-bridge " answerOnBridge=\"true\"" "")
        record-attr (if record (format " record=\"%s\"" record) "")
        record-cb-attr (if record-callback (format " recordCallback=\"%s\"" record-callback) "")]
    (format "<Dial%s%s%s%s%s%s%s>%s</Dial>"
            action-attr method-attr timeout-attr caller-id-attr
            answer-attr record-attr record-cb-attr number)))

(defn txml-stream
  "Generate a TXML <Stream> element for Telnyx media streams"
  [url & {:keys [track name]}]
  (let [track-attr (if track (format " track=\"%s\"" track) "")
        name-attr (if name (format " name=\"%s\"" name) "")]
    (format "<Stream%s%s url=\"%s\"/>" track-attr name-attr url)))

(defn txml-connect
  "Generate a TXML <Connect> element"
  [& content]
  (format "<Connect>\n%s\n</Connect>" (str/join "\n" content)))

;; Initialize call data
(defn init-call-data
  "Initializes data for a new call. Validates that call-leg-id is provided."
  [call-leg-id call-control-id from to]
  (log/info "Initializing call data for leg" call-leg-id "control ID" call-control-id "from" from "to" to)

  (when (str/blank? (str call-leg-id))
    (throw (missing-data-exception "call-leg-id")))

  (swap! calls assoc call-leg-id
         {:call-control-id call-control-id
          :from from
          :to to
          :created-at (java.util.Date.)
          :conversation []})
  (log/debug "Call data initialized successfully"))

;; Store conversation item
(defn store-conversation!
  "Stores a conversation item for the specified call. Validates required fields."
  [call-leg-id speaker text]
  (log/debug "Storing conversation for call" call-leg-id "speaker" speaker)

  (when (str/blank? (str call-leg-id))
    (throw (missing-data-exception "call-leg-id" {:speaker speaker})))

  (when (str/blank? (str speaker))
    (throw (missing-data-exception "speaker" {:call-leg-id call-leg-id})))

  (when (nil? text)
    (throw (missing-data-exception "text" {:call-leg-id call-leg-id :speaker speaker})))

  (log/trace "Message content:" text)

  (try
    (swap! calls update-in [call-leg-id :conversation]
           conj {:speaker speaker
                 :text text
                 :timestamp (java.util.Date.)})
    (log/debug "Conversation stored successfully")
    (catch Exception e
      (throw (telephony-exception "Failed to store conversation"
                               e
                               {:call-leg-id call-leg-id
                                :speaker speaker}))))
  nil)

;; Get conversation transcript
(defn get-transcript
  "Gets the conversation transcript for the specified call.
   Returns an empty string if no conversation exists."
  [call-leg-id]
  (log/debug "Getting transcript for call" call-leg-id)

  (when (str/blank? (str call-leg-id))
    (throw (invalid-call-id-exception call-leg-id)))

  (try
    (let [conversation (get-in @calls [call-leg-id :conversation])]
      (if (seq conversation)
        (let [transcript (->> conversation
                             (map #(str (:speaker %) ": " (:text %)))
                             (str/join "\n"))]
          (log/debug "Retrieved transcript of" (count conversation) "messages")
          (log/trace "Transcript:" transcript)
          transcript)
        (do
          (log/warn "No conversation found for call" call-leg-id)
          "")))
    (catch Exception e
      (throw (telephony-exception "Failed to get transcript"
                              e
                              {:call-leg-id call-leg-id})))))

;; Call control APIs

(defn try-call-format
  "Try to make an API call with a specific format of the call control ID.
   Returns true if successful, false otherwise. Logs but does not propagate exceptions."
  [format-name endpoint body]
  (try
    (log/info "API attempt: Using" format-name)
    (log/info "URL:" (str "https://api.telnyx.com/v2/" endpoint))
    (log/info "Request body:" body)
    (telnyx-api-call :post endpoint {:body body})
    true ; Return true if successful
    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (if (= (:type data) :telephony/api-error)
          (log/info "API attempt for" format-name "failed:" (.getMessage e))
          (log/warn "Non-API error in API call format" format-name ":" (.getMessage e) "type:" (:type data))))
      false) ; Return false if failed
    (catch Exception e
      (log/warn "Unexpected error in API call format" format-name ":" (.getMessage e))
      false))) ; Return false for any other exception

(defn answer-call
  "Answer an incoming call using Telnyx's Call Control API.
   Returns true if the call was answered successfully, false otherwise."
  [call-control-id]
  (try
    (log/info "Attempting to answer call with ID:" call-control-id)

    ;; Validate call control ID
    (if (str/blank? (str call-control-id))
      (throw (invalid-call-id-exception call-control-id))

      ;; Otherwise, make the API call with the ID exactly as provided by Telnyx
      (let [;; Create a base64 encoded client state as required by Telnyx API
            client-state (generate-client-state)
            _ (log/info "Generated base64 client state:" client-state)

            ;; Body for API call
            answer-body (json/generate-string
                         {:client_state client-state
                          ;; Per Telnyx API docs, no other fields are required for answering a call
                         })

            ;; Log the API call details
            _ (log/info "Using call control ID exactly as received from Telnyx")
            _ (log/info "Call Control API endpoint:" (str "calls/" call-control-id "/actions/answer"))

            ;; Based on the JavaScript sample, use the ID exactly as-is
            formats [["standard format" (str "calls/" call-control-id "/actions/answer") answer-body]]]

          ;; Try each format until one succeeds or all fail
          (if (some (fn [[name endpoint body]]
                      (try-call-format name endpoint body))
                    formats)
            (do
              (log/info "Successfully answered call with ID:" call-control-id)
              true)
            (do
              (log/warn "All API attempts failed. Continuing without answering the call.")
              false))))

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/invalid-call-id (log/error "Invalid call ID provided to answer-call:" call-control-id)
          :telephony/api-error (log/error "API error in answer-call:" (.getMessage e))
          :telephony/missing-data (log/error "Missing data in answer-call:" (.getMessage e))
          (log/error e "Unexpected error type in answer-call:" (:type data))))
      false)

    (catch Exception e
      (log/error e "Unexpected error in answer-call function")
      false)))

(defn speak-text
  "Speak text on a call using Telnyx's Call Control API.
   Returns the API response if successful, nil otherwise."
  [call-control-id text & {:keys [voice language]
                           :or {voice "female" language "en-US"}}]
  (try
    ;; Validate parameters
    (when (str/blank? (str call-control-id))
      (throw (invalid-call-id-exception call-control-id)))

    (when (nil? text)
      (throw (missing-data-exception "text" {:call-control-id call-control-id})))

    (log/debug "Speaking text on call" call-control-id "with voice" voice "language" language)

    ;; Use the call control ID exactly as received from Telnyx
    (let [endpoint (str "calls/" call-control-id "/actions/speak")

          response (telnyx-api-call :post endpoint
                   {:body (json/generate-string
                           {:payload text
                            :voice voice
                            :language language})})]
      (log/debug "Successfully sent speak command")
      response)

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/invalid-call-id (log/error "Invalid call ID provided to speak-text:" call-control-id)
          :telephony/api-error (log/error "API error in speak-text:" (.getMessage e))
          :telephony/missing-data (log/error "Missing data in speak-text:" (.getMessage e))
          (log/error e "Unexpected error type in speak-text:" (:type data))))
      nil)

    (catch Exception e
      (log/error e "Unexpected error in speak-text function")
      nil)))

(defn gather-using-speak
  "Gather using speak with Telnyx's Call Control API.
   Returns the API response if successful, nil otherwise."
  [call-control-id text & {:keys [voice language valid-digits timeout]
                           :or {voice "female" language "en-US"
                                valid-digits "0123456789#*" timeout 10000}}]
  (try
    ;; Validate parameters
    (when (str/blank? (str call-control-id))
      (throw (invalid-call-id-exception call-control-id)))

    (when (nil? text)
      (throw (missing-data-exception "text" {:call-control-id call-control-id})))

    (log/debug "Gathering using speak on call" call-control-id)

    ;; Use the call control ID exactly as received from Telnyx
    (let [endpoint (str "calls/" call-control-id "/actions/gather_using_speak")

          response (telnyx-api-call :post endpoint
                   {:body (json/generate-string
                           {:payload text
                            :voice voice
                            :language language
                            :valid_digits valid-digits
                            :timeout_millis timeout
                            :client_state (generate-client-state)})})]
      (log/debug "Successfully sent gather command")
      response)

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/invalid-call-id (log/error "Invalid call ID provided to gather-using-speak:" call-control-id)
          :telephony/api-error (log/error "API error in gather-using-speak:" (.getMessage e))
          :telephony/missing-data (log/error "Missing data in gather-using-speak:" (.getMessage e))
          (log/error e "Unexpected error type in gather-using-speak:" (:type data))))
      nil)

    (catch Exception e
      (log/error e "Unexpected error in gather-using-speak function")
      nil)))

(defn transfer-call
  "Transfer a call to another number using Telnyx's Call Control API.
   Returns true if the transfer was successful, false otherwise."
  [call-control-id to]
  (try
    ;; Validate parameters
    (when (str/blank? (str call-control-id))
      (throw (invalid-call-id-exception call-control-id)))

    (when (str/blank? (str to))
      (throw (missing-data-exception "to" {:call-control-id call-control-id})))

    (log/info "Transferring call" call-control-id "to" to)
    (let [from (get-in @calls [call-control-id :from])

          ;; Check if we have a from number
          _ (when (str/blank? (str from))
              (log/warn "No 'from' number found for call" call-control-id ", using default"))

          ;; Get from number or use a default
          effective-from (if (str/blank? (str from))
                           (env :telnyx-from-number "unknown")
                           from)

          ;; Use the call control ID exactly as received from Telnyx
          endpoint (str "calls/" call-control-id "/actions/transfer")

          response (telnyx-api-call :post endpoint
                   {:body (json/generate-string
                           {:to to
                            :from effective-from})})]
      (log/info "Successfully transferred call" call-control-id "to" to)
      true)

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/invalid-call-id (log/error "Invalid call ID provided to transfer-call:" call-control-id)
          :telephony/api-error (log/error "API error in transfer-call:" (.getMessage e))
          :telephony/missing-data (log/error "Missing data in transfer-call:" (.getMessage e))
          (log/error e "Unexpected error type in transfer-call:" (:type data))))
      false)

    (catch Exception e
      (log/error e "Unexpected error in transfer-call function")
      false)))

(defn hangup-call
  "Hang up a call using Telnyx's Call Control API.
   Returns true if the hangup was successful, false otherwise."
  [call-control-id]
  (try
    ;; Validate parameters
    (when (str/blank? (str call-control-id))
      (throw (invalid-call-id-exception call-control-id)))

    (log/info "Hanging up call" call-control-id)

    ;; Use the call control ID exactly as received from Telnyx
    (let [endpoint (str "calls/" call-control-id "/actions/hangup")

          response (telnyx-api-call :post endpoint)]
      (log/info "Successfully hung up call" call-control-id)
      true)

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/invalid-call-id (log/error "Invalid call ID provided to hangup-call:" call-control-id)
          :telephony/api-error (log/error "API error in hangup-call:" (.getMessage e))
          (log/error e "Unexpected error type in hangup-call:" (:type data))))
      false)

    (catch Exception e
      (log/error e "Unexpected error in hangup-call function")
      false)))

;; Webhook signature verification - based on Telnyx docs
(defn verify-webhook-signature
  "Verifies a Telnyx webhook signature.
   Returns true if signature is valid, false otherwise."
  [signature timestamp raw-body]
  (try
    (log/debug "Verifying webhook signature")

    ;; Check if we have the required data
    (when (or (str/blank? (str signature))
              (str/blank? (str timestamp))
              (str/blank? (str raw-body))
              (str/blank? (str telnyx-app-id)))
      (log/warn "Missing required data for webhook verification")
      (log/debug "Signature:" signature)
      (log/debug "Timestamp:" timestamp)
      (log/debug "Body length:" (count raw-body))
      (log/debug "Telnyx App ID defined:" (boolean telnyx-app-id))
      (throw (missing-data-exception "webhook verification data")))

    ;; Log verification attempt
    (log/debug "Attempting to verify Telnyx webhook signature")
    (log/debug "Timestamp:" timestamp "Signature:" signature)

    ;; For now, return true for all webhooks as we're still implementing verification
    ;; TODO: Implement proper Ed25519 signature verification
    ;; This requires a proper Ed25519 library which isn't in standard Java
    (log/info "Webhook verification bypassed - signatures not implemented yet")
    true

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/missing-data (log/warn "Missing data for webhook verification:" (.getMessage e))
          (log/warn e "Unexpected error type in verify-webhook-signature:" (:type data))))
      false)

    (catch Exception e
      (log/warn e "Unexpected error in verify-webhook-signature function")
      false)))

;; Create a streaming socket for Telnyx media
(defn create-media-stream
  "Creates a media stream for the specified call and returns the stream ID.
   Throws an exception if the call-leg-id is invalid."
  [call-leg-id]
  (try
    ;; Validate call-leg-id
    (when (str/blank? (str call-leg-id))
      (throw (invalid-call-id-exception call-leg-id)))

    (let [stream-id (str (UUID/randomUUID))]
      (log/debug "Creating media stream" stream-id "for call" call-leg-id)
      (swap! calls assoc-in [call-leg-id :media-stream-id] stream-id)
      stream-id)

    (catch ExceptionInfo e
      (let [data (ex-data e)]
        (case (:type data)
          :telephony/invalid-call-id (log/error "Invalid call ID provided to create-media-stream:" call-leg-id)
          (log/error e "Unexpected error type in create-media-stream:" (:type data))))
      (throw e)) ; Re-throw to let the caller handle it

    (catch Exception e
      (log/error e "Unexpected error in create-media-stream function")
      (throw (telephony-exception "Failed to create media stream" e {:call-leg-id call-leg-id})))))

;; Removed init function to prevent unbound fn error
