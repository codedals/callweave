(ns telephony-ai-assistant.speech
  (:require [clojure.core.async :as async :refer [>! <! go go-loop chan close! timeout]]
            [environ.core :refer [env]]
            [clojure.string :as str]
            [cheshire.core :as json]
            [org.httpkit.server :as server]
            [clj-http.client :as client]
            [babashka.fs :as fs]
            [buddy.sign.jwt :as jwt]
            [buddy.core.keys :as keys])
  (:import [java.util UUID Base64]
           [java.io ByteArrayOutputStream ByteArrayInputStream]
           [javax.sound.sampled AudioFormat AudioSystem AudioInputStream AudioFileFormat$Type AudioFormat$Encoding]
           [java.nio ByteBuffer]))

;; Configuration
(def google-credentials (env :google-credentials-json))
(def google-project-id (env :google-project-id))
(def speech-language-code (or (env :speech-language-code) "en-US"))
(def audio-dir (or (env :audio-dir) "temp-audio"))

;; Audio format constants for Telnyx Media Streams (same as Twilio: 8KHz 16-bit mono mulaw)
(def audio-format (AudioFormat. 8000.0 16 1 true false))

;; Store for active media streams
(def active-streams (atom {}))

;; Store for speech recognition results
(def recognition-results (atom {}))

;; Ensure audio directory exists
(defn ensure-audio-dir []
  (when-not (fs/exists? audio-dir)
    (fs/create-dir audio-dir)))

;; Generate a new stream ID
(defn generate-stream-id []
  (str (UUID/randomUUID)))

;; Convert mulaw audio to PCM for Google Speech API
(defn convert-mulaw-to-pcm [audio-data]
  (let [input-stream (ByteArrayInputStream. audio-data)
        audio-in (AudioSystem/getAudioInputStream input-stream)
        converted-format (AudioFormat. 16000.0 16 1 true false)
        converted-stream (AudioSystem/getAudioInputStream converted-format audio-in)
        out-stream (ByteArrayOutputStream.)]
    (let [buffer (byte-array 4096)
          bytes-read (.read converted-stream buffer)]
      (when (pos? bytes-read)
        (.write out-stream buffer 0 bytes-read)))
    (.toByteArray out-stream)))

;; Generate JWT token for Google authentication
(defn generate-jwt-token []
  (try
    (let [credentials (json/parse-string google-credentials true)
          current-time (quot (System/currentTimeMillis) 1000)
          expiration-time (+ current-time 3600)
          claim-set {:iss (:client_email credentials)
                     :scope "https://www.googleapis.com/auth/cloud-platform"
                     :aud "https://oauth2.googleapis.com/token"
                     :exp expiration-time
                     :iat current-time}
          header {:alg "RS256" :typ "JWT"}
          private-key (:private_key credentials)]
      (jwt/sign claim-set private-key {:header header :alg :rs256}))
    (catch Exception e
      (println "Error generating JWT token:" (.getMessage e))
      nil)))

;; Function to get Google auth token
(defn get-google-auth-token []
  (try
    (let [credentials (json/parse-string google-credentials true)
          response (client/post "https://oauth2.googleapis.com/token"
                               {:form-params {:grant_type "urn:ietf:params:oauth:grant-type:jwt-bearer"
                                             :assertion (generate-jwt-token)}
                                :as :json})]
      (-> response :body :access_token))
    (catch Exception e
      (println "Error getting Google auth token:" (.getMessage e))
      nil)))

;; Create a Google Speech-to-Text streaming recognition request
(defn create-google-speech-request [stream-id]
  (client/post "https://speech.googleapis.com/v1p1beta1/speech:streamingRecognize"
               {:headers {"Content-Type" "application/json"
                         "Authorization" (str "Bearer " (get-google-auth-token))}
                :body (json/generate-string
                      {:config {:encoding "LINEAR16"
                                :sample_rate_hertz 16000
                                :language_code speech-language-code
                                :model "phone_call"
                                :use_enhanced true
                                :enable_automatic_punctuation true}
                       :streaming_config {:streaming_features {:interim_results true}}})
                :as :stream}))

;; Send audio data to Google's streaming API
(defn send-audio-to-google [stream-id audio-data]
  (println "Attempting to send audio to Google for stream:" stream-id)
  (if-let [stream (get-in @active-streams [stream-id :google-stream])]
    (try
      (println "Found Google stream for:" stream-id)
      (let [encoded (.encodeToString (Base64/getEncoder) audio-data)
            request {:audio_content encoded}
            request-json (json/generate-string request)
            _ (println "Prepared request, JSON length:" (count request-json))]
        (println "Writing to Google stream")
        (.write stream (.getBytes request-json))
        (println "Successfully wrote audio data to Google stream"))
      (catch Exception e
        (println "Error sending audio to Google:" (.getMessage e))
        (println "Exception class:" (class e))
        (println "Stack trace:" (.getStackTrace e))))
    (println "ERROR: No Google stream found for stream ID:" stream-id)))

;; Process recognition results from Google
(defn handle-recognition-result [stream-id result]
  (println "Processing recognition result for stream:" stream-id)
  (try
    (let [_ (println "Parsing result JSON, result length:" (count result))
          result-data (json/parse-string result true)
          _ (println "Parsed result data:" (pr-str result-data))

          is-final (get-in result-data [:results 0 :is_final] false)
          transcript (get-in result-data [:results 0 :alternatives 0 :transcript] "")]

      (println "Recognition result - Final:" is-final "Transcript:" transcript)

      (swap! active-streams update stream-id
             (fn [stream-data]
               (-> stream-data
                   (assoc :transcript transcript)
                   (assoc :is-final is-final))))

      (println "Updated active stream with transcript")

      (when is-final
        (println "Result is final, storing in recognition results")
        (swap! recognition-results assoc stream-id transcript)
        (println "Stored final result in recognition_results map")))
    (catch Exception e
      (println "Error handling recognition result:" (.getMessage e))
      (println "Exception class:" (class e))
      (println "Stack trace:" (.getStackTrace e)))))

;; Finalize speech recognition
(defn finalize-speech-recognition [stream-id]
  (when-let [stream-data (get @active-streams stream-id)]
    (try
      (when-let [google-stream (:google-stream stream-data)]
        (.close google-stream))

      (when-let [results-channel (:results-channel stream-data)]
        (close! results-channel))

      (catch Exception e
        (println "Error finalizing speech recognition:" (.getMessage e))))

    (swap! active-streams dissoc stream-id)))

;; Start a speech recognition session
(defn start-speech-recognition [stream-id]
  (println "Starting speech recognition for stream ID:" stream-id)
  (go
    (try
      (println "Creating Google Speech API request for stream:" stream-id)
      (let [google-stream (create-google-speech-request stream-id)
            _ (println "Got Google stream response, creating results channel")
            results-channel (chan)]

        (println "Setting up active stream for:" stream-id)
        (swap! active-streams update stream-id
               (fn [stream-data]
                 (let [updated (assoc stream-data
                                 :google-stream google-stream
                                 :results-channel results-channel
                                 :transcript ""
                                 :is-final false)]
                   (println "Updated stream data with Google stream and results channel")
                   updated)))

        ;; Start processing results
        (println "Starting go-loop to process results")
        (go-loop []
          (println "Waiting for results on channel")
          (when-let [result (<! results-channel)]
            (println "Received result from Google, length:" (count result))
            (handle-recognition-result stream-id result)
            (recur)))

        (println "Speech recognition setup complete for stream:" stream-id))

      (catch Exception e
        (println "Error starting speech recognition:" (.getMessage e))
        (println "Exception class:" (class e))
        (println "Stack trace:" (.getStackTrace e))))))

;; Process media stream messages
(defn process-media-message
  "Process media messages from WebSocket connections.
   Takes a stream ID and message content as parameters."
  [stream-id message]
  (try
    (println "Processing media message for stream:" stream-id)
    (println "Message type:" (type message) "length:" (count message))

    (let [message-data (try
                         (json/parse-string message true)
                         (catch Exception e
                           (println "ERROR parsing JSON message:" (.getMessage e))
                           (println "Message content (first 100 chars):" (subs message 0 (min 100 (count message))))
                           nil))]

      (if (nil? message-data)
        (println "Failed to parse message as JSON, skipping processing")
        (do
          (println "Media message event type:" (:event message-data))
          (case (:event message-data)
            "connected" (do
                         (println "Media stream connected:" stream-id)
                         (println "Connection details:" (pr-str (dissoc message-data :payload))))

            "start" (do
                     (println "Media stream start event received for stream:" stream-id)
                     (println "Starting speech recognition")
                     (start-speech-recognition stream-id)
                     (println "Speech recognition started"))

            "media" (do
                     (println "Media chunk received for stream:" stream-id)
                     (if-let [payload (:payload message-data)]
                       (try
                         (println "Payload found, length:" (count payload))
                         (let [audio-chunk (.decode (Base64/getDecoder) payload)
                               _ (println "Decoded audio chunk, size:" (count audio-chunk) "bytes")
                               processed-audio (convert-mulaw-to-pcm audio-chunk)
                               _ (println "Converted audio to PCM, size:" (count processed-audio) "bytes")]
                           (println "Sending audio to Google for stream:" stream-id)
                           (send-audio-to-google stream-id processed-audio)
                           (println "Audio sent to Google successfully"))
                         (catch Exception e
                           (println "Error processing audio chunk:" (.getMessage e))
                           (println "Stack trace:" (.getStackTrace e))))
                       (println "WARNING: Media event without payload for stream:" stream-id)))

            "stop" (do
                    (println "Media stream stop event received for stream:" stream-id)
                    (finalize-speech-recognition stream-id)
                    (println "Speech recognition finalized"))

            (println "Unknown media event:" (:event message-data) "for stream:" stream-id)))))

    (catch Exception e
      (println "ERROR in process-media-message:" (.getMessage e))
      (println "Exception class:" (class e))
      (println "Stack trace:" (.getStackTrace e))
      (try
        (println "Failed to process message:"
                 (if (< (count message) 100)
                   message
                   (str (subs message 0 100) "...")))
        (catch Exception ex
          (println "Could not display message content:" (.getMessage ex)))))))

;; Create a new media stream connection
(defn create-media-stream [call-leg-id]
  (let [stream-id (generate-stream-id)]
    (swap! active-streams assoc stream-id {:call-leg-id call-leg-id})
    stream-id))

;; Handle incoming WebSocket connection for media streams
(defn handle-media-stream [request]
  (let [stream-id (get-in request [:params :stream-id])]
    (println "WebSocket connection attempt for stream ID:" stream-id)
    (println "Request parameters:" (pr-str (:params request)))
    (println "Active streams:" (pr-str (keys @active-streams)))

    (if-let [stream-data (get @active-streams stream-id)]
      (do
        (println "Found active stream data. Call leg ID:" (:call-leg-id stream-data))
        (server/with-channel request channel
          (println "WebSocket channel established for stream:" stream-id)
          (println "Channel object:" (pr-str (class channel)))
          (swap! active-streams assoc-in [stream-id :channel] channel)
          (println "Updated active streams with channel")

          (server/on-receive channel (fn [message]
                                      (println "Received media message for stream:" stream-id "length:" (count message))
                                      (process-media-message stream-id message)))

          (server/on-close channel (fn [status]
                                    (println "WebSocket closed for stream:" stream-id "with status:" status)
                                    (finalize-speech-recognition stream-id)))))
      (do
        (println "ERROR: Stream not found for ID:" stream-id)
        (println "Available stream IDs:" (str/join ", " (keys @active-streams)))
        {:status 404
         :body "Stream not found"}))))

;; Check if we have speech recognition results
(defn get-speech-result [stream-id]
  (get @recognition-results stream-id))

;; Clear speech recognition result after processing
(defn clear-speech-result! [stream-id]
  (swap! recognition-results dissoc stream-id))
