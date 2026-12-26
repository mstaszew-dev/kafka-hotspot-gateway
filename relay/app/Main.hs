{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import ApRelay.Bucket (takeTokens)
import ApRelay.Consumer (consumerBucket, handleBatch, oldestAge)
import ApRelay.Guard (loadMarks, saveMarks)
import ApRelay.Stats (renderStats, writeAtomic)
import ApRelay.Kafka qualified as AK
import ApRelay.Producer (bulkCapFor, newCaps, newQueues, nextBulk, nextPrio, pumpOne, readerStep)
import ApRelay.Topics
import ApRelay.Tun (openTun, readPacket, writePacket)
import Control.Concurrent (forkFinally, newEmptyMVar, putMVar, takeMVar, threadDelay)
import Control.Exception (SomeException, bracket, throwIO, try)
import Control.Monad (forM_, forever, unless, when)
import qualified Data.ByteString as BS
import Data.IORef (atomicModifyIORef', modifyIORef', newIORef, readIORef, writeIORef)
import Data.Maybe (fromMaybe)
import Data.Int (Int64)
import qualified Data.Map as Map
import Data.Time.Clock.POSIX (getPOSIXTime)
import GHC.Clock (getMonotonicTimeNSec)
import Kafka.Producer (KafkaProducer, closeProducer, newProducer)
import Data.List (sort)
import System.Environment (getArgs, lookupEnv)
import System.Exit (exitFailure)
import System.Posix.Types (Fd)
import System.IO (BufferMode (LineBuffering), hPutStrLn, hSetBuffering, stderr, stdout)

main :: IO ()
main = do
  hSetBuffering stdout LineBuffering
  hSetBuffering stderr LineBuffering
  args <- getArgs
  case args of
    ["topics", "create", octetStr] -> withOctet octetStr $ \octet -> do
      results <- withProducer $ \kp -> createClientTopics kp octet
      forM_ results $ \res -> case res of
        Right name -> putStrLn ("created " ++ name)
        Left err
          | isAlreadyExists err -> putStrLn "exists (kept)"
          | otherwise -> die (show err)
    ["topics", "remove", octetStr] -> withOctet octetStr $ \octet -> do
      res <- withProducer $ \kp -> removeClientTopics kp octet
      case res of
        Right names -> forM_ names $ \n -> putStrLn ("deleted " ++ n)
        Left err -> die (show err)
    ["topics", "list"] -> do
      res <- withProducer listTopics
      case res of
        Right names -> forM_ (sort names) putStrLn
        Left err -> die (show err)
    ["run", octetStr, upStr, downStr] -> withOctet octetStr $ \octet ->
      case (,) <$> parseRate upStr <*> parseRate downStr of
        Right (up, down) -> runRelay octet up down
        Left err -> die err
    _ -> die "usage: ap-relay topics create|remove <octet> | topics list | run <octet> <up_bytes_s> <down_bytes_s>"

withOctet :: String -> (Int -> IO ()) -> IO ()
withOctet s action = case parseOctet s of
  Left err -> die err
  Right octet -> action octet

withProducer :: (KafkaProducer -> IO a) -> IO a
withProducer action =
  bracket (newProducer brokerProps) (either (const (pure ())) closeProducer) $ \res ->
    case res of
      Left err -> die (show err)
      Right kp -> action kp

nowSec :: IO Double
nowSec = do
  ns <- getMonotonicTimeNSec
  pure (fromIntegral ns / 1e9)

wallMs :: IO Int64
wallMs = floor . (* 1000) <$> getPOSIXTime

parseRate :: String -> Either String Int
parseRate s = case reads s of
  [(rate, "")] | rate > 0 -> Right rate
  _ -> Left ("bad bytes/s rate: " ++ s)

runRelay :: Int -> Int -> Int -> IO ()
runRelay octet up down = do
  fdIn <- openTun ("pppin" ++ show octet)
  fdOut <- openTun ("pppout" ++ show octet)
  stopped <- newEmptyMVar
  let start name action = forkFinally action (putMVar stopped . (,) name)
  _ <- start "up producer" (runProducer Up fdIn octet up)
  _ <- start "up consumer" (runConsumer Up fdOut octet up)
  _ <- start "down producer" (runProducer Down fdOut octet down)
  _ <- start "down consumer" (runConsumer Down fdIn octet down)
  (name, res) <- takeMVar stopped
  die (name ++ " stopped: " ++ either show (const "no error") res)

runProducer :: Direction -> Fd -> Int -> Int -> IO ()
runProducer dir fd octet rate = do
  let name = clientName octet dir
  kpPrio <- AK.newProducer (name ++ "-prio") 16
  kpBulk <- AK.newProducer (name ++ "-bulk") (bulkCapFor (fromIntegral rate))
  seqs <- newIORef Map.empty
  counters <- newIORef (0 :: Int, 0 :: Int, 0 :: Int)
  queues <- newQueues (bulkCapFor (fromIntegral rate))
  let bump f = atomicModifyIORef' counters $ \c -> (f c, ())
      dropped = bump $ \(p, b, d) -> (p, b, d + 1)
      sendPkt prio topic key val seqN = do
        res <- try (AK.produceDrop (if prio then kpPrio else kpBulk) topic key val seqN)
        case res of
          Left (e :: SomeException) -> do
            dropped
            hPutStrLn stderr ("produce drop: " ++ show e)
          Right True -> pure ()
          Right False -> dropped
      pace s = when (s > 0) $ threadDelay (round (s * 1e6))
      readerLoop = do
        res <- try (readerStep queues (readPacket fd))
        case res of
          Left (e :: SomeException) -> do
            hPutStrLn stderr ("read retry: " ++ show e)
            threadDelay 100000
          Right (len, enqueued) ->
            bump $ \(p, b, d) -> (p + 1, b + len, d + fromEnum (not enqueued))
        readerLoop
      logLoop = do
        threadDelay 10000000
        (p, b, d) <- atomicModifyIORef' counters ((0, 0, 0),)
        putStrLn (name ++ " in_pkts=" ++ show p ++ " in_bytes=" ++ show b ++ " dropped=" ++ show d)
        logLoop
  start <- nowSec
  caps <- newIORef (newCaps (fromIntegral rate) start)
  let lane next = forever (pumpOne (next queues) nowSec pace sendPkt dir octet seqs caps)
  stopped <- newEmptyMVar
  forM_ [readerLoop, logLoop, lane nextPrio, lane nextBulk] $ \action ->
    forkFinally action (putMVar stopped)
  takeMVar stopped >>= either throwIO pure

runConsumer :: Direction -> Fd -> Int -> Int -> IO ()
runConsumer dir fd octet rate = do
  let name = clientName octet dir
  kc <- AK.newConsumerK name [topicName octet dir p | p <- allProtos] False
  start <- nowSec
  bucketRef <- newIORef (consumerBucket (fromIntegral rate) start)
  stateDir <- fromMaybe "/var/lib/ap-relay" <$> lookupEnv "AP_STATE_DIR"
  let marksFile = stateDir ++ "/" ++ name ++ ".mark"
      statsFile = stateDir ++ "/stats-" ++ name ++ ".json"
  marks <- loadMarks marksFile >>= newIORef
  stats <- newIORef Map.empty
  counters <- newIORef (0 :: Int, 0 :: Int, 0 :: Int)
  let writePkt pkt = do
        now <- nowSec
        bucket <- readIORef bucketRef
        let (bucket', sleep) = takeTokens bucket now (BS.length pkt)
        writeIORef bucketRef bucket'
        when (sleep > 0) $ threadDelay (round (sleep * 1e6))
        writePacket fd pkt
        modifyIORef' counters $ \(seen, written, bytes) ->
          (seen, written + 1, bytes + BS.length pkt)
      go maxAge pending lastCommit lastLog saved = do
        records <- AK.pollBatch kc 32
        polled <- wallMs
        let maxAge' = max maxAge (oldestAge polled records)
        unless (null records) $ do
          _ <- handleBatch wallMs marks stats (saveMarks marksFile) records writePkt
          modifyIORef' counters $ \(seen, written, bytes) ->
            (seen + length records, written, bytes)
        now <- nowSec
        let due = now - lastCommit >= 1
            waiting = pending || not (null records)
        when (due && waiting) $ AK.commit kc
        current <- readIORef stats
        saved' <-
          if due && current /= saved
            then writeAtomic statsFile (renderStats current) >> pure current
            else pure saved
        let pending' = waiting && not due
            lastCommit' = if due then now else lastCommit
        if now - lastLog >= 10
          then do
            (seen, written, bytes) <- readIORef counters
            putStrLn
              ( name ++ " out_pkts=" ++ show written
                  ++ " out_bytes=" ++ show bytes
                  ++ " not_written=" ++ show (seen - written)
                  ++ " max_age_ms=" ++ show maxAge'
              )
            writeIORef counters (0, 0, 0)
            go 0 pending' lastCommit' now saved'
          else go maxAge' pending' lastCommit' lastLog saved'
  go 0 False start start Map.empty

die :: String -> IO a
die msg = do
  hPutStrLn stderr msg
  exitFailure
