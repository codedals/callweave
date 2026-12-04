(ns telephony-ai-assistant.core
  (:require [org.httpkit.server :as server]
            [compojure.core :refer :all]
            [compojure.route :as route]
            [ring.middleware.defaults :refer [wrap-defaults api-defaults]]
            [ring.middleware.json :refer [wrap-json-response wrap-json-body]]
            [clojure.string :as str]
            [clojure.tools.logging :as log]
            [environ.core :refer [env]]
            [cheshire.core :as json]
            [clj-http.client :as client]
            [clojure.core.async :as async :refer [go go-loop <! >! chan]]
            [telephony-ai-assistant.streaming :as streaming]
            [telephony-ai-assistant.speech :as speech]
            [telephony-ai-assistant.telephony :as telephony])
  (:gen-class))

;; Configuration
(def secret-code (env :secret-code))

;; Store for streaming call responses
(def call-streams (atom {}))

;; Handle AI response streaming
(defn handle-ai-response [call-leg-id transcript]
  (let [response-id (streaming/create-streaming-response call-leg-id)
        stream-id (speech/create-media-stream call-leg-id)
        response-callback (fn [chunks]
                            (if (= chunks [:complete])
                              (streaming/mark-streaming-response-complete response-id)
                              (do
                                (doseq [chunk chunks]
                                  (telephony/store-conversation! call-leg-id "AI" chunk))
                                (streaming/add-response-chunks response-id chunks))))]

    ;; Store the stream ID for later use
    (swap! call-streams assoc response-id {:stream-id stream-id})

    ;; Start the streaming process
    (streaming/stream-ai-response transcript response-callback)

    ;; Schedule completion after a timeout (in case the stream hangs)
    (go
      (<! (async/timeout 15000))  ;; 15 second timeout
      (streaming/mark-streaming-response-complete response-id))

    ;; Return the response ID
    response-id))

;; Generate TXML for streaming responses
(defn generate-streaming-txml [response-id]
  (if-let [chunk (streaming/get-next-chunk response-id)]
    (telephony/generate-txml
      (telephony/txml-say chunk)
      (if (streaming/has-more-chunks? response-id)
        (telephony/txml-redirect (str "/stream-next/" response-id))
        (telephony/txml-redirect (str "/listen/" (get-in @call-streams [response-id :stream-id])))))

    ;; No chunk available yet, but more are coming
    (if (streaming/has-more-chunks? response-id)
      (telephony/generate-txml
        (telephony/txml-pause :length 1)
        (telephony/txml-redirect (str "/stream-next/" response-id)))

      ;; No more chunks and none coming
      (telephony/generate-txml
        (telephony/txml-redirect "/handle-no-response")))))

;; Handle incoming call webhook
(defn handle-incoming-call [request]
  (println "\n\n******* INCOMING CALL WEBHOOK ********")

  ;; Print basic request details for debugging
  (println "Headers:" (:headers request))
  (println "Request method:" (:request-method request))
  (println "URI:" (:uri request))

  (try
    ;; Step 1: Extract and parse the request body
    (let [;; Before accessing the request body, log the signature headers for debugging
          signature (get-in request [:headers "telnyx-signature-ed25519"])
          timestamp (get-in request [:headers "telnyx-timestamp"])

          _ (println "Telnyx signature:" signature)
          _ (println "Telnyx timestamp:" timestamp)

          ;; Use the body string we already extracted in our middleware (most reliable)
          preserved-body-string (:body-string request)

          ;; Log if we found it
          _ (when preserved-body-string
              (println "Found preserved body string from middleware, length:" (count preserved-body-string)))

          ;; Get the raw input stream or object (fallback)
          body-input-stream (:body request)

          ;; Fallback if we don't have body-string from middleware
          input-stream-body-string
          (when (and (nil? preserved-body-string)
                     body-input-stream
                     (not (string? body-input-stream))
                     (not (map? body-input-stream))
                     (not (vector? body-input-stream)))
            (try
              (let [body-content (slurp body-input-stream)]
                (println "Read from input stream as fallback, length:" (count body-content))
                body-content)
              (catch Exception e
                (println "Error reading body input stream as fallback:" (.getMessage e))
                nil)))

          ;; Use string body directly if that's what we have (fallback)
          string-body (when (and (nil? preserved-body-string)
                                 (nil? input-stream-body-string)
                                 (string? body-input-stream))
                        (println "Using raw string body as fallback, length:" (count body-input-stream))
                        body-input-stream)

          ;; Special case: handle pre-parsed JSON objects
          string-from-object (when (and (nil? preserved-body-string)
                                        (nil? input-stream-body-string)
                                        (nil? string-body)
                                        (or (map? body-input-stream) (vector? body-input-stream)))
                               (try
                                 (println "Body is already a parsed object, converting back to string")
                                 (json/generate-string body-input-stream)
                                 (catch Exception e
                                   (println "Error converting object to string:" (.getMessage e))
                                   nil)))

          ;; Combine all possible body sources, prioritizing preserved string
          raw-body-string (or preserved-body-string
                              input-stream-body-string
                              string-body
                              string-from-object
                              "")

          ;; Print raw body for debugging - limit output length for long payloads
          _ (if (> (count raw-body-string) 500)
              (println "Raw body string (truncated):" (subs raw-body-string 0 500) "...")
              (println "Raw body string:" raw-body-string))

          ;; Also check parsed body from middleware
          body-params (:body-params request)
          _ (println "body-params from middleware:" (pr-str body-params))

          ;; Verify webhook signature
          _ (when (and signature timestamp (not-empty raw-body-string))
              (println "Attempting to verify webhook signature")
              (if (telephony/verify-webhook-signature signature timestamp raw-body-string)
                (println "Webhook signature verified successfully!")
                (println "WARNING: Webhook signature verification failed!")))

          ;; Try all possible sources for JSON body
          json-body (or
                     ;; 1. First check if the :body itself is already parsed JSON (common pattern)
                     (when (or (map? body-input-stream) (vector? body-input-stream))
                       (println "Using already parsed JSON from :body")
                       body-input-stream)

                     ;; 2. Use body-params if middleware parsed it (our middleware attempts this)
                     (when body-params
                       (println "Using JSON from :body-params middleware")
                       body-params)

                     ;; 3. Try to parse JSON directly from raw body string
                     (when (not-empty raw-body-string)
                       (try
                         (println "Attempting to parse raw JSON body string...")
                         (let [parsed (json/parse-string raw-body-string)]
                           (println "Successfully parsed JSON:" (json/generate-string parsed {:pretty true}))
                           parsed)
                         (catch Exception e
                           (println "JSON parsing error:" (.getMessage e))
                           ;; Try to parse JSON with more aggressive error handling
                           (try
                             (println "Attempting more lenient parsing...")
                             (let [fixed-json (-> raw-body-string
                                                (str/replace #"\n" " ")
                                                (str/replace #"\r" " ")
                                                (str/trim))]
                               (json/parse-string fixed-json))
                             (catch Exception e2
                               (println "Lenient parsing also failed:" (.getMessage e2))

                               ;; One last attempt - if it looks like JSON but isn't parsing,
                               ;; try to extract just the JSON portion with regex
                               (try
                                 (println "Attempting to extract JSON with regex...")
                                 (if-let [matches (re-find #"\{.*\}" raw-body-string)]
                                   (let [json-part (json/parse-string matches)]
                                     (println "Successfully extracted JSON with regex")
                                     json-part)
                                   (do
                                     (println "No JSON-like patterns found in body")
                                     nil))
                                 (catch Exception e3
                                   (println "All JSON parsing methods failed")
                                   nil)))))))

                     ;; 4. Fallback to empty map if everything fails
                     {})

          ;; Log JSON body for debugging
          _ (println "JSON body:" (json/generate-string json-body {:pretty true}))

          ;; Structured extraction of important fields
          data (get json-body "data")
          event-type (get-in json-body ["data" "event_type"])
          payload (get-in json-body ["data" "payload"])

          ;; Key fields we expect in a Telnyx call.initiated webhook
          call-control-id (get-in json-body ["data" "payload" "call_control_id"])
          call-leg-id (get-in json-body ["data" "payload" "call_leg_id"])
          call-session-id (get-in json-body ["data" "payload" "call_session_id"])
          from (get-in json-body ["data" "payload" "from"])
          to (get-in json-body ["data" "payload" "to"])
          direction (get-in json-body ["data" "payload" "direction"])

          ;; Print extracted fields for debugging
          _ (println "\nExtracted fields:")
          _ (println "Event type:" event-type)
          _ (println "Call control ID:" call-control-id)
          _ (println "Call leg ID:" call-leg-id)
          _ (println "Call session ID:" call-session-id)
          _ (println "From:" from)
          _ (println "To:" to)
          _ (println "Direction:" direction)

          ;; Check if this is the expected payload structure
          valid-payload? (and data
                             (= event-type "call.initiated")
                             payload
                             call-control-id
                             call-leg-id)

          _ (println "Received valid Telnyx call.initiated payload:" valid-payload?)

          ;; Get host for webhook responses
          host (or (get-in request [:headers "host"])
                 (get-in request [:headers "x-forwarded-host"])
                 (env :hostname)
                 "localhost:3000")

          ;; Check for missing data and log a clear error
          _ (when (nil? call-control-id)
              (println "ERROR: Missing call_control_id in webhook payload. This should NEVER happen with Telnyx!"))

          ;; If we don't have valid data, use fallbacks with error IDs
          final-call-control-id (if call-control-id
                                 call-control-id
                                 "ERROR-MISSING-CALL-CONTROL-ID")

          final-call-leg-id (if call-leg-id
                             call-leg-id
                             "ERROR-MISSING-CALL-LEG-ID")

          final-from (or from "unknown-caller")
          final-to (or to "unknown-recipient")]

      ;; Log final values we'll use
      (println "\nUsing values:")
      (println "Call control ID:" final-call-control-id)
      (println "Call leg ID:" final-call-leg-id)
      (println "From:" final-from)
      (println "To:" final-to)
      (println "Host:" host)

      ;; Initialize call data
      (telephony/init-call-data final-call-leg-id final-call-control-id final-from final-to)
      (telephony/store-conversation! final-call-leg-id "System" "Call initiated")

      ;; Only try to answer via API if we have a valid call control ID from webhook
      (when call-control-id
        (try
          (log/info "Answering call via API - ID:" call-control-id)
          (let [answer-result (telephony/answer-call call-control-id)]
            (if answer-result
              (log/info "Call answered successfully via API")
              (log/warn "Failed to answer call via API")))
          (catch Exception e
            (log/error e "Error answering call via API"))))

      ;; Generate TXML response for Telnyx
      (let [stream-id (speech/create-media-stream final-call-leg-id)

            ;; Check for missing speech/AI configuration
            speech-config-ok? (and (env :google-credentials-json) (env :google-project-id))
            ai-config-ok? (env :ai-api-key)

            ;; Get exact host for WebSocket URL - ensure we use HTTPS and no trailing slashes
            websocket-host (-> host
                             (str/replace #"^http://" "")  ; Strip http:// if present
                             (str/replace #"^https://" "") ; Strip https:// if present
                             (str/replace #"/$" ""))       ; Strip trailing slash if present

            _ (println "Original host from request:" host)
            _ (println "Using host for WebSocket connection:" websocket-host)

            ;; Create WebSocket URL - use ws:// for localhost, wss:// for all others
            ws-protocol (if (or (= websocket-host "localhost:3000")
                               (str/starts-with? websocket-host "localhost:"))
                         "ws://"
                         "wss://")
            _ (println "Using WebSocket protocol:" ws-protocol)

            websocket-url (str ws-protocol websocket-host "/media-stream/" stream-id)
            _ (println "Complete WebSocket URL:" websocket-url)

            ;; Create appropriate TXML based on configuration
            txml (if (and speech-config-ok? ai-config-ok?)
                   ;; Normal flow with speech recognition and AI
                   (do
                     (println "Using full AI assistant flow with speech recognition")
                     (telephony/generate-txml
                      (telephony/txml-say "Hello, this is an AI assistant. How can I help you today?"
                                          :voice "female"
                                          :language "en-US")
                      (telephony/txml-pause :length 1)
                      (telephony/txml-connect
                       (telephony/txml-stream websocket-url))
                      (telephony/txml-redirect (str "/listen/" stream-id))))

                   ;; Missing configuration - provide appropriate message
                   (do
                     (println "WARNING: Missing speech or AI configuration, using basic response")
                     (let [error-msg (cond
                                       (not speech-config-ok?) "I'm sorry, but speech recognition is not configured properly. Please check the system configuration."
                                       (not ai-config-ok?) "I'm sorry, but AI response generation is not configured properly. Please check the system configuration."
                                       :else "I'm sorry, but there's a configuration issue with the AI assistant. Please check the system configuration.")]
                       (telephony/generate-txml
                        (telephony/txml-say error-msg
                                            :voice "female"
                                            :language "en-US")
                        (telephony/txml-pause :length 2)
                        (telephony/txml-say "The call will now end. Goodbye."
                                            :voice "female"
                                            :language "en-US")))))]

        ;; Log generated TXML
        (println "Generated TXML response")

        ;; Return TXML response
        {:status 200
         :headers {"Content-Type" "application/xml"}
         :body txml}))

    ;; Handle and log any exceptions
    (catch Exception e
      (println "Exception in webhook processing:" (.getMessage e))
      (log/error e "Exception in webhook processing")

      ;; Return error response
      {:status 500
       :headers {"Content-Type" "application/json"}
       :body {:error "Internal server error"}})))

;; Handle speech recognition listener
(defn handle-listening [request stream-id]
  (println "Handling listening for stream ID:" stream-id)
  (println "Active streams keys:" (pr-str (keys @speech/active-streams)))
  (println "Recognition results keys:" (pr-str (keys @speech/recognition-results)))

  (let [wait-param (get-in request [:params "wait"] "0")
        wait-time (Integer/parseInt wait-param)
        max-wait 30]

    (println "Wait time:" wait-time "/" max-wait)
    (println "Looking for speech recognition result for stream:" stream-id)

    (if-let [transcript (speech/get-speech-result stream-id)]
      ;; We have a recognized speech result
      (let [_ (println "Found speech recognition result for stream:" stream-id)
            _ (println "Transcript:" transcript)
            call-leg-id (get-in @speech/active-streams [stream-id :call-leg-id])
            _ (println "Call leg ID:" call-leg-id)
            call-control-id (get-in @telephony/calls [call-leg-id :call-control-id])
            _ (println "Call control ID:" call-control-id)]

        ;; Clear the result so we don't process it again
        (speech/clear-speech-result! stream-id)
        (println "Cleared speech result from recognition results")

        ;; Store the transcript
        (telephony/store-conversation! call-leg-id "Caller" transcript)
        (println "Stored transcript in conversation history")

        ;; Check for secret code in transcript
        (if (and (seq secret-code) (str/includes? transcript secret-code))
          ;; Forward to human
          (do
            (println "Secret code detected, forwarding to human")
            (telephony/store-conversation! call-leg-id "System" "Secret code detected, forwarding to human")
            (let [personal-number (env :personal-phone-number)]
              (println "Transferring to:" personal-number)
              (telephony/transfer-call call-control-id personal-number)
              (println "Call transfer initiated")
              {:status 200
               :headers {"Content-Type" "application/xml"}
               :body (telephony/generate-txml
                      (telephony/txml-say "Transferring you to a human. Please hold."))}))

          ;; Process with AI
          (do
            (println "Processing transcript with AI...")
            (let [full-transcript (telephony/get-transcript call-leg-id)
                  _ (println "Full transcript for AI processing:" full-transcript)
                  response-id (handle-ai-response call-leg-id full-transcript)
                  _ (println "Created AI response with ID:" response-id)
                  txml (generate-streaming-txml response-id)
                  _ (println "Generated TXML for streaming response")]
              (println "Returning TXML response with AI-generated content")
              {:status 200
               :headers {"Content-Type" "application/xml"}
               :body txml}))))

      ;; No speech result yet, continue waiting or timeout
      (do
        (println "No speech result yet for stream:" stream-id)
        (if (< wait-time max-wait)
          ;; Continue waiting
          (do
            (println "Continuing to wait for speech (" (inc wait-time) "/" max-wait ")")
            {:status 200
             :headers {"Content-Type" "application/xml"}
             :body (telephony/generate-txml
                    (telephony/txml-pause :length 1)
                    (telephony/txml-redirect (str "/listen/" stream-id "?wait=" (inc wait-time))))})

          ;; Timeout - restart listening
          (do
            (println "Listening timeout reached, restarting...")
            {:status 200
             :headers {"Content-Type" "application/xml"}
             :body (telephony/generate-txml
                    (telephony/txml-say "I didn't hear anything. Please try again.")
                    (telephony/txml-redirect "/restart-listening"))}))))))

;; Handle next chunk in streaming response
(defn handle-stream-next [request response-id]
  (println "Handling next chunk for streaming response ID:" response-id)
  (let [txml (generate-streaming-txml response-id)]
    (println "Generated TXML for next chunk")
    {:status 200
     :headers {"Content-Type" "application/xml"}
     :body txml}))

;; Handle call status webhook
(defn handle-call-status [request]
  (let [params (:params request)
        event (get params "event")
        call-leg-id (get params "call_leg_id")]

    (case event
      "call.hangup" (println "Call ended:" call-leg-id)
      "call.machine.detection.ended" (println "Voicemail detected:" call-leg-id)
      (println "Received call status event:" event))

    {:status 200
     :body "OK"}))

;; Handle speech recognition webhook
(defn handle-speech-webhook [request]
  (let [params (:params request)
        call-leg-id (get params "call_leg_id")
        transcript (get params "transcript")]

    (telephony/store-conversation! call-leg-id "Caller" transcript)

    {:status 200
     :body "OK"}))

;; Get call notes API
(defn get-call-notes [request]
  (let [call-leg-id (get-in request [:params :call-leg-id])]
    (if-let [call-data (get @telephony/calls call-leg-id)]
      {:status 200
       :body {:success true
              :call_leg_id call-leg-id
              :notes (:conversation call-data)}}
      {:status 404
       :body {:success false
              :error "Call not found"}})))

;; Restart listening route handler
(defn handle-restart-listening [request]
  (println "Restarting listening process")
  (let [call-leg-id (or (get-in request [:params "call_leg_id"])
                        (get-in request [:params :call_leg_id]))
        _ (println "Call leg ID for restart:" call-leg-id)]

    (if call-leg-id
      (let [call-control-id (get-in @telephony/calls [call-leg-id :call-control-id])
            stream-id (speech/create-media-stream call-leg-id)
            _ (println "Created new media stream:" stream-id "for call leg:" call-leg-id)]

        (println "Returning TXML with new stream connection")
        {:status 200
         :headers {"Content-Type" "application/xml"}
         :body (telephony/generate-txml
                (telephony/txml-say "Let's try again. What can I help you with?"
                                    :voice "female"
                                    :language "en-US")
                (telephony/txml-pause :length 1)
                (telephony/txml-connect
                 (telephony/txml-stream (str "wss://" (env :hostname "localhost:3000") "/media-stream/" stream-id)))
                (telephony/txml-redirect (str "/listen/" stream-id)))})

      ;; No call leg ID provided
      (do
        (println "No call leg ID provided for restart")
        {:status 400
         :headers {"Content-Type" "application/xml"}
         :body (telephony/generate-txml
                (telephony/txml-say "Sorry, there was a problem with the call. Please try again later."
                                    :voice "female"
                                    :language "en-US"))}))))

;; Routes
(defroutes app-routes
  (POST "/webhook" [] handle-incoming-call)
  (POST "/status" [] handle-call-status)
  (POST "/speech" [] handle-speech-webhook)
  (GET "/listen/:stream-id" [stream-id]
       (fn [request] (handle-listening request stream-id)))
  (GET "/stream-next/:response-id" [response-id]
       (fn [request] (handle-stream-next request response-id)))
  (GET "/media-stream/:stream-id" [] speech/handle-media-stream)
  (GET "/restart-listening" [] handle-restart-listening)
  (GET "/notes/:call-leg-id" [] get-call-notes)
  (route/not-found "Not Found"))

;; Custom middleware for special webhook handling
(defn preserve-body-input-stream
  "Middleware that preserves the original request body while still parsing JSON.
   This enables later code to reread the body even after parsing."
  [handler]
  (fn [request]
    (let [;; Get the original body input stream or string
          body (:body request)

          ;; Handle different body types differently
          [updated-request body-for-log]
          (cond
            ;; Case 1: Already a string (common with some HTTP client libraries)
            (string? body)
            (do
              (println "Request body is already a string, length:" (count body))
              [(assoc request
                 :body body
                 :body-string body
                 :original-body-type :string)
               (if (> (count body) 500)
                 (str (subs body 0 500) "...")
                 body)])

            ;; Case 2: JSON already parsed into a data structure
            (or (map? body) (vector? body))
            (do
              (println "Request body is already a data structure of type:" (type body))
              (let [body-str (json/generate-string body)]
                [(assoc request
                   :body body
                   :body-string body-str
                   :original-body-type :data)
                 (if (> (count body-str) 500)
                   (str (subs body-str 0 500) "...")
                   body-str)]))

            ;; Case 3: Input stream - read it once and preserve it
            (and body (not (string? body)))
            (try
              (println "Request body is an input stream, trying to read...")
              (let [body-str (slurp body)
                    _ (println "Successfully read" (count body-str) "bytes from input stream")
                    updated-req (assoc request
                                  :body (java.io.ByteArrayInputStream. (.getBytes body-str "UTF-8"))
                                  :body-string body-str
                                  :original-body-type :stream)]
                [updated-req
                 (if (> (count body-str) 500)
                   (str (subs body-str 0 500) "...")
                   body-str)])
              (catch Exception e
                (println "Error reading body input stream:" (.getMessage e)
                         "- will pass request through unchanged")
                [request "Error reading body"]))

            ;; Case 4: Body is nil or something unexpected
            :else
            (do
              (println "Request body is nil or unexpected type:" (type body))
              [request "No body"]))]

      ;; Log what we found (outside the binding)
      (println "Request body type:" (:original-body-type updated-request "unknown")
               "Content:" body-for-log)

      ;; Pass the updated request to the handler
      (handler updated-request))))

;; Special string replacement middleware to handle Telnyx webhook issue
(defn fix-malformed-json
  "Middleware to handle a specific Telnyx webhook formatting issue.
   In some cases, Telnyx sends a string that starts with '<' which breaks JSON parsing.
   This middleware detects and fixes such cases before JSON parsing."
  [handler]
  (fn [request]
    (let [content-type (get-in request [:headers "content-type"])
          body-input-stream (:body request)]

      ;; Only process JSON requests with body
      (if (and content-type
               (str/includes? content-type "application/json")
               body-input-stream)
        (try
          ;; Check if body can be read as a string
          (let [body-str (slurp body-input-stream)
                updated-request (if (str/starts-with? body-str "<{")
                                  (do
                                    (println "WARNING: Detected malformed JSON starting with '<{'. Fixing...")
                                    ;; Fix by removing the leading '<' character
                                    (let [fixed-json (str/replace-first body-str #"^<" "")]
                                      (println "Fixed JSON body: Removed leading '<' character")
                                      (-> request
                                          (assoc :body (java.io.ByteArrayInputStream.
                                                       (.getBytes fixed-json "UTF-8")))
                                          (assoc :body-string fixed-json))))
                                  (-> request
                                      (assoc :body (java.io.ByteArrayInputStream.
                                                   (.getBytes body-str "UTF-8")))
                                      (assoc :body-string body-str)))]
            (handler updated-request))
          (catch Exception e
            (println "Error in fix-malformed-json middleware:" (.getMessage e))
            (handler request)))

        ;; Pass through unchanged if not JSON or no body
        (handler request)))))

;; App middleware
(def app
  (-> app-routes
      ;; First fix any malformed JSON that might break parsing
      fix-malformed-json
      ;; Then preserve raw body for webhook processing
      preserve-body-input-stream
      ;; Parse JSON body without using keywords, so we can access fields with string keys
      ;; This matches what we're doing in our code
      (wrap-json-body {:keywords? false
                       :body-params-key :body-params
                       :bigdecimals true
                       :options {:coercion true}})
      (wrap-json-response)
      ;; Use minimal middleware to avoid interference with JSON parsing
      (wrap-defaults (-> api-defaults
                         (assoc-in [:params :multipart] false)
                         (assoc-in [:params :urlencoded] false)))))

;; Environment variable validation
(defn validate-environment!
  "Validates that all required environment variables are present"
  []
  (log/info "Validating environment variables...")
  (let [required-vars [:telnyx-api-key :telnyx-app-id :telnyx-connection-id]
        speech-vars [:google-credentials-json :google-project-id]
        ai-vars [:ai-api-key :ai-provider]
        optional-vars [:personal-phone-number :port :secret-code :ai-model]
        missing-required (filter #(nil? (env %)) required-vars)
        missing-speech (filter #(nil? (env %)) speech-vars)
        missing-ai (filter #(nil? (env %)) ai-vars)]

    ;; Log the status of all variables
    (doseq [v (concat required-vars speech-vars ai-vars optional-vars)]
      (if (env v)
        (log/info "Found environment variable:" v)
        (if (or (some #{v} required-vars) (some #{v} speech-vars) (some #{v} ai-vars))
          (log/error "Missing required environment variable:" v)
          (log/warn "Missing optional environment variable:" v))))

    ;; Transfers remain disabled unless the operator sets a transfer code.
    (when-not (seq secret-code)
      (log/info "Human transfer is disabled because no secret code is configured"))

    ;; Log specific warnings for missing speech or AI variables
    (when (seq missing-speech)
      (log/warn "Missing speech recognition variables:" missing-speech)
      (log/warn "Speech recognition will not work without these variables!"))

    (when (seq missing-ai)
      (log/warn "Missing AI response variables:" missing-ai)
      (log/warn "AI responses will not work without these variables!"))

    ;; Return validation result
    (if (seq missing-required)
      (do
        (log/error "Missing required environment variables:" missing-required)
        false)
      (do
        (log/info "All required core variables are present")
        (when (or (seq missing-speech) (seq missing-ai))
          (log/warn "Some functionality may be limited due to missing configuration"))
        true))))

;; Define our own initialization functions to avoid calling unbound functions

;; Initialize telephony module
(defn init-telephony []
  (println "Initializing telephony module...")
  (log/info "Initializing telephony module with Telnyx")

  ;; Validate required configuration
  (let [telnyx-api-key (env :telnyx-api-key)
        telnyx-app-id (env :telnyx-app-id)
        telnyx-connection-id (env :telnyx-connection-id)]

    (when (str/blank? telnyx-api-key)
      (println "Warning: Telnyx API key is missing, API calls will fail")
      (log/warn "Telnyx API key is missing, API calls will fail"))

    (when (str/blank? telnyx-app-id)
      (println "Warning: Telnyx App ID is missing, some webhook validations may fail")
      (log/warn "Telnyx App ID is missing, some webhook validations may fail"))

    (when (str/blank? telnyx-connection-id)
      (println "Warning: Telnyx Connection ID is missing, some call control formats may fail")
      (log/warn "Telnyx Connection ID is missing, some call control formats may fail")))

  (println "Telephony module initialized successfully")
  (log/info "Telephony module initialized")
  true)

;; Initialize streaming module
(defn init-streaming []
  (println "Initializing streaming module...")

  ;; Ensure temp directory exists
  (let [temp-dir (or (env :temp-audio-dir) "temp-audio")]
    (try
      (let [dir (java.io.File. temp-dir)]
        (when-not (.exists dir)
          (.mkdirs dir)
          (println "Created temp directory:" temp-dir)))
      (catch Exception e
        (println "Warning: Failed to create temp directory:" (.getMessage e))
        (log/warn "Failed to create temp directory:" (.getMessage e)))))

  ;; Check for AI API credentials
  (if (env :ai-api-key)
    (let [ai-provider (or (env :ai-provider) "openai")]
      (println "AI provider configured:" ai-provider)
      (log/info "AI provider configured:" ai-provider)

      ;; Validate model configuration
      (let [model (env :ai-model)]
        (when model
          (println "AI model configured:" model)
          (log/info "AI model configured:" model))))
    (do
      (println "WARNING: AI API key is missing")
      (println "AI responses will not work without valid credentials")
      (log/warn "AI API key is missing - AI responses will not function")))

  (println "Streaming module initialized successfully")
  true)

;; Initialize speech module
(defn init-speech []
  (println "Initializing speech module...")

  ;; Ensure audio directory exists
  (let [audio-dir (or (env :audio-dir) "temp-audio")]
    (try
      (let [dir (java.io.File. audio-dir)]
        (when-not (.exists dir)
          (.mkdirs dir)
          (println "Created audio directory:" audio-dir)))
      (catch Exception e
        (println "Warning: Failed to create audio directory:" (.getMessage e))
        (log/warn "Failed to create audio directory:" (.getMessage e)))))

  ;; Check for Google Cloud Speech API credentials
  (if (and (env :google-credentials-json) (env :google-project-id))
    (try
      ;; Basic validation of Google credentials format
      (let [credentials (json/parse-string (env :google-credentials-json))]
        (if (and (get credentials "client_email") (get credentials "private_key"))
          (do
            (println "Google Speech API credentials validated successfully")
            (log/info "Google Speech API credentials validated successfully"))
          (do
            (println "WARNING: Google Speech API credentials appear to be incomplete")
            (log/warn "Google Speech API credentials appear to be incomplete"))))
      (catch Exception e
        (println "ERROR: Invalid Google Speech API credentials:" (.getMessage e))
        (log/error "Invalid Google Speech API credentials:" (.getMessage e))))
    (do
      (println "WARNING: Google Speech API credentials are missing")
      (println "Speech recognition will not work without valid credentials")
      (log/warn "Google Speech API credentials are missing - speech recognition will not function")))

  (println "Speech module initialized successfully")
  true)

;; Main function with simpler initialization
(defn -main [& args]
  (println "Starting telephony AI assistant...")
  (log/info "Starting telephony AI assistant...")

  ;; Validate environment
  (if (validate-environment!)
    (do
      ;; Initialize subsystems directly
      (println "Initializing all subsystems...")
      (init-telephony)
      (init-streaming)
      (init-speech)

      ;; Start server
      (let [port (Integer/parseInt (or (env :port) "3000"))]
        (println "Starting server on port" port)
        (log/info "Starting server on port" port)
        (server/run-server app {:port port})
        (println "Server started successfully")
        (log/info "Server started successfully")))

    ;; Failed validation
    (do
      (println "ERROR: Failed to start due to missing environment variables")
      (log/error "Failed to start due to missing environment variables")
      (System/exit 1))))
