module ApRelay.Stats (Stat (..), Stats, countPacket, countRepeat, renderStats, writeAtomic) where

import Data.List (intercalate)
import qualified Data.Map as Map
import System.Posix.Files (rename)

data Stat = Stat
  { sPackets :: Int,
    sBytes :: Int,
    sWaitMs :: Int,
    sRepeats :: Int
  }
  deriving stock (Show, Eq)

type Stats = Map.Map String Stat

add :: Stat -> String -> Stats -> Stats
add stat topic = Map.insertWith plus topic stat
  where
    plus (Stat a b c d) (Stat e f g h) = Stat (a + e) (b + f) (c + g) (d + h)

countPacket :: String -> Int -> Int -> Stats -> Stats
countPacket topic bytes waitMs = add (Stat 1 bytes waitMs 0) topic

countRepeat :: String -> Stats -> Stats
countRepeat = add (Stat 0 0 0 1)

renderStats :: Stats -> String
renderStats stats = "{\"topics\":{" ++ intercalate "," (map entry (Map.toList stats)) ++ "}}"
  where
    entry (topic, Stat p b w r) =
      show topic ++ ":{\"packets\":" ++ show p ++ ",\"bytes\":" ++ show b ++ ",\"waitMs\":" ++ show w ++ ",\"repeats\":" ++ show r ++ "}"

writeAtomic :: FilePath -> String -> IO ()
writeAtomic path content = do
  writeFile (path ++ ".tmp") content
  rename (path ++ ".tmp") path
