module Main (main) where

import ApRelay.Bucket
import ApRelay.Consumer (consumerBucket, handleBatch, oldestAge)
import ApRelay.Guard (Mark (..), advance, isNew, loadMarks, saveMarks)
import ApRelay.Stats (Stat (..), countPacket, countRepeat, renderStats, writeAtomic)
import ApRelay.Frame
import ApRelay.Kafka (drainBatch)
import ApRelay.Producer (bulkCapFor, newCaps, newQueues, nextBulk, nextPrio, pumpOne, readerStep)
import ApRelay.Topics
import ApRelay.Tun (ifreqBytes)
import Control.Concurrent (forkIO, newEmptyMVar, putMVar, takeMVar)
import Control.Exception (bracket)
import Control.Monad (foldM, forM_, replicateM_, when)
import Data.Either (isLeft)
import System.Timeout (timeout)
import Data.IORef (atomicModifyIORef', newIORef, readIORef, writeIORef, modifyIORef')
import Data.Bits ((.&.))
import System.Posix.Files (fileMode, getFileStatus)
import System.Posix.Temp (mkdtemp)
import Data.Word (Word8)
import qualified Data.Map as Map
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BSC
import System.Directory (removeFile, removePathForcibly)
import System.IO (hClose, openTempFile)
import Test.Hspec

main :: IO ()
main = hspec $ do
  describe "topicName" $ do
    it "up tcp" $ topicName 46 Up Tcp `shouldBe` "client46_up_tcp"
    it "down icmp" $ topicName 1 Down Icmp `shouldBe` "client1_down_icmp"
  describe "parseOctet" $ do
    it "rejects out of range" $ parseOctet "300" `shouldSatisfy` isLeft
  frameSpec
  tunSpec
  drainSpec
  producerSpec
  consumerSpec
  guardSpec
  statsSpec

ipv4Tcp, ipv4Udp, ipv6Icmp :: BS.ByteString
ipv4Tcp = BS.pack ([0x45, 0, 0, 28] ++ replicate 5 0 ++ [6] ++ replicate 10 0 ++ replicate 8 0)
ipv4Udp = BS.pack ([0x45, 0, 0, 28] ++ replicate 5 0 ++ [17] ++ replicate 10 0 ++ replicate 8 0)
ipv6Icmp = BS.pack ([0x60] ++ replicate 5 0 ++ [58] ++ replicate 34 0)

frameSpec :: Spec
frameSpec = do
  describe "frame" $ do
    it "roundtrip" $
      parseFrame (buildFrame ipv4Tcp) `shouldBe` Right (0x0021, ipv4Tcp)
    it "bad frame rejected" $
      parseFrame (BS.pack [0xff, 0x03]) `shouldSatisfy` isLeft
  describe "classify" $ do
    it "tcp udp icmpv6" $ do
      classify ipv4Tcp `shouldBe` Tcp
      classify ipv4Udp `shouldBe` Udp
      classify ipv6Icmp `shouldBe` Icmp
    it "short packet is Other" $
      classify (BS.pack [0x45, 0x00]) `shouldBe` Other
    it "ipv4 protocol numbers" $
      map (classify . ipv4) [1, 2, 6, 17, 47, 50, 51, 132, 89]
        `shouldBe` [Icmp, Igmp, Tcp, Udp, Gre, Esp, Ah, Sctp, Other]
    it "ipv6 next header numbers" $
      map (classify . ipv6) [58, 6, 17, 47, 50, 51, 132, 0]
        `shouldBe` [Icmp, Tcp, Udp, Gre, Esp, Ah, Sctp, Other]
  describe "clientTopics" $ do
    it "one queue per protocol and direction" $ do
      length (clientTopics 46) `shouldBe` 18
      forM_ ["tcp", "udp", "icmp", "igmp", "gre", "esp", "ah", "sctp", "other"] $ \p ->
        clientTopics 46 `shouldContain` ["client46_up_" ++ p]
      clientTopics 46 `shouldContain` ["client46_down_tcp"]
  describe "bucket" $ do
    it "burst then wait" $ do
      let b0 = newBucket 1000 1000 0
          (b1, s1) = takeTokens b0 0 1000
          (_, s2) = takeTokens b1 0 1000
      s1 `shouldBe` 0
      s2 `shouldSatisfy` (> 0.9)
    it "debt is kept in full, never forgiven" $ do
      let b = spendTokens (newBucket 1000 1000 0) 0 3000
      snd (takeTokens b 0 500) `shouldBe` 2.5

tunSpec :: Spec
tunSpec = describe "ifreqBytes" $
  it "name, zero padding, TUN flags, 64 bytes" $
    ifreqBytes "pppin4"
      `shouldBe` (BSC.pack "pppin4" <> BS.replicate 10 0 <> BS.pack [0x01, 0x10] <> BS.replicate 46 0)

nextQueued qs = timeout 1000 (nextPrio qs) >>= maybe (nextBulk qs) pure

drainSpec :: Spec
drainSpec = describe "drainBatch" $ do
  let run ready maxN = do
        queue <- newIORef (ready :: [Maybe Int])
        waits <- newIORef []
        let poll ms = do
              modifyIORef' waits (++ [ms])
              q <- readIORef queue
              case q of
                (x : rest) -> writeIORef queue rest >> pure x
                [] -> pure Nothing
        got <- drainBatch poll maxN
        (,) got <$> readIORef waits
  it "waits only for the first record" $
    run [Just 1, Just 2, Nothing, Just 3] 4 `shouldReturn` ([1, 2], [100, 0, 0])
  it "nothing ready: one wait, empty batch" $
    run [] 4 `shouldReturn` ([], [100])
  it "stops at the batch limit" $
    run (map Just [1 .. 6]) 4 `shouldReturn` ([1, 2, 3, 4], [100, 0, 0, 0])

ipv4, ipv6 :: Word8 -> BS.ByteString
ipv4 n = BS.pack ([0x45, 0, 0, 28] ++ replicate 5 0 ++ [n] ++ replicate 18 0)
ipv6 n = BS.pack ([0x60] ++ replicate 5 0 ++ [n] ++ replicate 34 0)

sizedIpv4 :: Word8 -> Int -> BS.ByteString
sizedIpv4 n len = ipv4 n <> BS.replicate (len - 28) 0

producerSpec :: Spec
producerSpec = describe "pumpOne" $ do
  let feed qs packets = do
        tunQ <- newIORef packets
        let readPkt = do
              (p : rest) <- readIORef tunQ
              writeIORef tunQ rest
              pure p
        mapM (\_ -> readerStep qs readPkt) packets
      pump dir clock rate qs n = do
        sent <- newIORef []
        sleeps <- newIORef []
        seqs <- newIORef Map.empty
        let pace s = modifyIORef' sleeps (++ [s])
            sendPkt prio topic _ val seqN = modifyIORef' sent (++ [(prio, topic, val, seqN)])
        caps <- newIORef (newCaps rate 0)
        replicateM_ n (pumpOne (nextQueued qs) clock pace sendPkt dir 46 seqs caps)
        (,) <$> readIORef sent <*> readIORef sleeps
      still = pure 0
  it "packet goes to the up tcp topic, framed, seq 0" $ do
    qs <- newQueues 16
    _ <- feed qs [ipv4 6]
    ([(_, topic, val, seqN)], sleeps) <- pump Up still 16000 qs 1
    topic `shouldBe` "client46_up_tcp"
    BS.take 2 val `shouldBe` BS.pack [0xff, 0x03]
    seqN `shouldBe` 0
    sleeps `shouldBe` [0]
  it "down direction uses the down topic" $ do
    qs <- newQueues 16
    _ <- feed qs [ipv4 47]
    ([(_, topic, _, _)], _) <- pump Down still 32000 qs 1
    topic `shouldBe` "client46_down_gre"
  it "over the cap: delayed, not dropped" $ do
    qs <- newQueues 16
    _ <- feed qs (replicate 5 (sizedIpv4 6 1500))
    (sent, sleeps) <- pump Up still 16000 qs 5
    length sent `shouldBe` 5
    sleeps `shouldBe` [0, 0, 0, 0, 1500 / 16000]
  it "ping jumps ahead of queued TCP, at once" $ do
    qs <- newQueues 16
    _ <- feed qs (replicate 4 (sizedIpv4 6 1500) ++ [sizedIpv4 1 100])
    (sent, sleeps) <- pump Up still 16000 qs 5
    length sent `shouldBe` 5
    head sent `shouldSatisfy` (\(_, t, _, _) -> t == "client46_up_icmp")
    sleeps `shouldBe` [0, 0, 0, 0, 100 / 16000]
  it "small packet jumps ahead of queued bulk" $ do
    qs <- newQueues 16
    _ <- feed qs [sizedIpv4 6 1500, sizedIpv4 6 100]
    (sent, sleeps) <- pump Up still 16000 qs 2
    map (\(_, _, v, _) -> BS.length v) sent `shouldBe` [104, 1504]
    sleeps `shouldBe` [0, 0]
  it "pumpOne marks ping and small packets prio, bulk not" $ do
    qs <- newQueues 16
    _ <- feed qs [sizedIpv4 6 1500, sizedIpv4 1 100, sizedIpv4 6 100]
    (sent, _) <- pump Up still 16000 qs 3
    map (\(p, _, _, _) -> p) sent `shouldBe` [True, True, False]
  it "fast lane has its own burst: second big ping waits" $ do
    qs <- newQueues 16
    _ <- feed qs (replicate 2 (sizedIpv4 1 1000))
    (sent, sleeps) <- pump Up still 16000 qs 2
    length sent `shouldBe` 2
    sleeps `shouldBe` [0, 500 / 16000]
  it "fast lane: a small packet does not wait for bulk debt" $ do
    qs <- newQueues 16
    caps <- newIORef (newCaps 16000 0)
    seqs <- newIORef Map.empty
    sleeps <- newIORef []
    let pace s = modifyIORef' sleeps (++ [s])
        send _ _ _ _ _ = pure ()
        step = pumpOne (nextQueued qs) still pace send Up 46 seqs caps
    _ <- feed qs (replicate 6 (sizedIpv4 6 1500))
    replicateM_ 6 step
    _ <- feed qs [sizedIpv4 6 100]
    step
    readIORef sleeps `shouldReturn` [0, 0, 0, 0, 1500 / 16000, 3000 / 16000, 0]
  it "fast lane: a small packet is sent while bulk is still asleep" $ do
    qs <- newQueues 16
    _ <- feed qs [sizedIpv4 6 1500, sizedIpv4 6 100]
    caps <- newIORef (newCaps 16000 0)
    seqs <- newIORef Map.empty
    sent <- newIORef []
    asleep <- newEmptyMVar
    wake <- newEmptyMVar
    done <- newEmptyMVar
    let send _ _ _ frame _ = atomicModifyIORef' sent (\xs -> (xs ++ [BS.length frame], ()))
    _ <- forkIO $ do
      pumpOne (nextBulk qs) still (\_ -> putMVar asleep () >> takeMVar wake) send Up 46 seqs caps
      putMVar done ()
    takeMVar asleep
    pumpOne (nextPrio qs) still (\_ -> pure ()) send Up 46 seqs caps
    readIORef sent `shouldReturn` [104]
    putMVar wake ()
    takeMVar done
    readIORef sent `shouldReturn` [104, 1504]
  it "ping counts against the cap" $ do
    qs <- newQueues 16
    _ <- feed qs (sizedIpv4 1 1000 : replicate 4 (sizedIpv4 6 1500))
    (sent, sleeps) <- pump Up still 16000 qs 5
    length sent `shouldBe` 5
    sleeps `shouldBe` [0, 0, 0, 0, 0.0625]
  it "burst is 375 ms of the cap before packets wait" $ do
    let immediate rate = do
          qs <- newQueues 32
          _ <- feed qs (replicate 20 (sizedIpv4 6 1500))
          (_, ss) <- pump Down still rate qs 20
          pure (length (takeWhile (== 0) ss))
    immediate 32000 `shouldReturn` 8
    immediate 16000 `shouldReturn` 4
  it "a low cap still passes one full packet at once" $ do
    qs <- newQueues 16
    _ <- feed qs [sizedIpv4 6 1500]
    (sent, sleeps) <- pump Down still 1000 qs 1
    length sent `shouldBe` 1
    sleeps `shouldBe` [0]
  it "bulk queue full: bulk dropped, ping still taken" $ do
    qs <- newQueues 2
    feed qs (replicate 3 (sizedIpv4 6 1500)) `shouldReturn` [(1500, True), (1500, True), (1500, False)]
    feed qs [sizedIpv4 1 100] `shouldReturn` [(100, True)]
  it "bulk queue holds about a quarter second of the cap" $ do
    bulkCapFor 16000 `shouldBe` 1
    bulkCapFor 32000 `shouldBe` 2
    bulkCapFor 1000000 `shouldBe` 4
  it "consumer guard drains a backlog while the producer stays at full rate" $ do
    qs <- newQueues 4096
    _ <- feed qs (replicate 2001 (sizedIpv4 6 1500))
    clockRef <- newIORef (0 :: Double)
    admitted <- newIORef []
    seqs <- newIORef Map.empty
    let pace s = modifyIORef' clockRef (+ s)
        send _ _ _ frame _ = do
          t <- readIORef clockRef
          modifyIORef' admitted ((t, BS.length frame - 4) :)
    caps <- newIORef (newCaps 16000 0)
    replicateM_ 2001 (pumpOne (nextQueued qs) (readIORef clockRef) pace send Up 46 seqs caps)
    records <- reverse <$> readIORef admitted
    let consume (bucket, free, delays) (t, n) =
          let start = max free t
              (bucket', sleep) = takeTokens bucket start n
              done = start + sleep
           in (bucket', done, (t, done - t) : delays)
        stalledUntil = 0.5
        (_, _, waited) = foldl consume (consumerBucket 16000 0, stalledUntil, []) records
    maximum [d | (t, d) <- waited, t > 5] `shouldSatisfy` (< 0.001)
  it "time is read when the packet is sent, not when it was queued" $ do
    qs <- newQueues 16
    _ <- feed qs (replicate 5 (sizedIpv4 6 1500))
    calls <- newIORef (0 :: Int)
    let clock = do
          n <- readIORef calls
          writeIORef calls (n + 1)
          pure (if n >= 4 then 1 else 0)
    (sent, sleeps) <- pump Up clock 16000 qs 5
    length sent `shouldBe` 5
    sleeps `shouldSatisfy` all (== 0)

consumerSpec :: Spec
consumerSpec = describe "handleBatch" $ do
  let frameOf body = BS.pack [0xff, 0x03, 0x00, 0x21] <> BSC.pack body
      frame = frameOf "PAYLOAD"
      topic = "client46_down_tcp"
      rec off ts = (topic, off, ts, frame)
      run nowMs records = do
        written <- newIORef []
        marks <- newIORef Map.empty
        stats <- newIORef Map.empty
        n <- handleBatch (pure nowMs) marks stats (\_ -> pure ()) records (\pkt -> modifyIORef' written (++ [pkt]))
        (,) n <$> readIORef written
  it "queue age is that of the oldest record" $
    oldestAge 2000 [rec 0 1900, rec 1 1500, rec 2 1999] `shouldBe` 500
  it "queue age of an empty batch is 0" $
    oldestAge 2000 [] `shouldBe` 0
  it "frame stripped and written" $
    run 2000 [rec 0 1000] `shouldReturn` (1, [BSC.pack "PAYLOAD"])
  it "record older than 1000 ms dropped" $
    run 2001 [rec 0 1000, rec 1 1500] `shouldReturn` (1, [BSC.pack "PAYLOAD"])
  it "ping is written first" $
    run 2000 [(topic, 0, 1900, frameOf "T"), ("client46_down_icmp", 0, 1900, frameOf "P")]
      `shouldReturn` (2, [BSC.pack "P", BSC.pack "T"])
  it "records of one topic stay in offset order" $
    run 2000 [(topic, 0, 1900, frameOf (replicate 300 'B')), (topic, 1, 1900, frameOf "S")]
      `shouldReturn` (2, [BSC.pack (replicate 300 'B'), BSC.pack "S"])
  it "a write failure propagates" $ do
    let writePkt pkt = when (pkt == BSC.pack "BAD") (ioError (userError "write failed"))
    marks <- newIORef Map.empty
    stats <- newIORef Map.empty
    handleBatch (pure 1500) marks stats (\_ -> pure ()) [rec 0 1000, (topic, 1, 1001, frameOf "BAD")] writePkt
      `shouldThrow` anyIOException
    readIORef marks `shouldReturn` Map.fromList [(topic, Mark 0 1000)]
  it "a redelivered record is not written again, and is counted" $ do
    marks <- newIORef Map.empty
    stats <- newIORef Map.empty
    saved <- newIORef []
    written <- newIORef (0 :: Int)
    let deliver = handleBatch (pure 1500) marks stats (\m -> modifyIORef' saved (++ [m])) [rec 0 1000] (\_ -> modifyIORef' written (+ 1))
    deliver `shouldReturn` 1
    deliver `shouldReturn` 0
    readIORef written `shouldReturn` 1
    readIORef saved `shouldReturn` [Map.fromList [(topic, Mark 0 1000)]]
    readIORef stats `shouldReturn` Map.fromList [(topic, Stat 1 7 500 1)]

guardSpec :: Spec
guardSpec = describe "repeat guard" $ do
  let marks = advance "t" 5 100 Map.empty
  it "a new topic passes" $ isNew Map.empty "t" 0 0 `shouldBe` True
  it "same or older offset and time is a repeat" $ do
    isNew marks "t" 5 100 `shouldBe` False
    isNew marks "t" 4 99 `shouldBe` False
  it "a later offset passes" $ isNew marks "t" 6 100 `shouldBe` True
  it "a recreated topic passes: offset restarts, time is newer" $ do
    isNew marks "t" 0 101 `shouldBe` True
    advance "t" 0 101 marks `shouldBe` Map.fromList [("t", Mark 0 101)]
  it "an older time at a later offset keeps the newest time" $
    advance "t" 6 90 marks `shouldBe` Map.fromList [("t", Mark 6 100)]
  it "marks survive a restart" $ withTempDir $ \dir -> do
    let file = dir ++ "/client46-up.mark"
        two = advance "u" 1 2 marks
    saveMarks file two
    loadMarks file `shouldReturn` two
  it "no file means no marks" $ withTempDir $ \dir ->
    loadMarks (dir ++ "/none") `shouldReturn` Map.empty

statsSpec :: Spec
statsSpec = describe "stats" $ do
  it "renders the JSON the monitor reads" $
    renderStats (countRepeat "b" (countPacket "a" 10 3 (countPacket "a" 5 4 Map.empty)))
      `shouldBe` "{\"topics\":{\"a\":{\"packets\":2,\"bytes\":15,\"waitMs\":7,\"repeats\":0},\"b\":{\"packets\":0,\"bytes\":0,\"waitMs\":0,\"repeats\":1}}}"
  it "writes a file the monitor user can read" $ withTempDir $ \dir -> do
    writeAtomic (dir ++ "/s.json") "{}"
    readFile (dir ++ "/s.json") `shouldReturn` "{}"
    st <- getFileStatus (dir ++ "/s.json")
    fileMode st .&. 0o044 `shouldBe` 0o044

withTempDir :: (FilePath -> IO a) -> IO a
withTempDir = bracket (mkdtemp "/tmp/ap-spec-") removePathForcibly
