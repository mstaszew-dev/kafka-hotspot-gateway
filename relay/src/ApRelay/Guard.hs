module ApRelay.Guard (Mark (..), Marks, isNew, advance, loadMarks, saveMarks) where

import ApRelay.Stats (writeAtomic)
import Control.Exception (catch, throwIO)
import qualified Data.ByteString.Char8 as BSC
import Data.Int (Int64)
import qualified Data.Map as Map
import System.IO.Error (isDoesNotExistError)
import Text.Read (readMaybe)

data Mark = Mark
  { markOffset :: Int64,
    markTs :: Int64
  }
  deriving stock (Show, Eq)

type Marks = Map.Map String Mark

isNew :: Marks -> String -> Int64 -> Int64 -> Bool
isNew marks topic off ts = case Map.lookup topic marks of
  Nothing -> True
  Just (Mark o t) -> off > o || ts > t

advance :: String -> Int64 -> Int64 -> Marks -> Marks
advance topic off ts = Map.alter (Just . step) topic
  where
    step Nothing = Mark off ts
    step (Just m@(Mark o t))
      | off > o = Mark off (max ts t)
      | ts > t = Mark off ts
      | otherwise = m

saveMarks :: FilePath -> Marks -> IO ()
saveMarks path marks =
  writeAtomic path (unlines [unwords [topic, show o, show t] | (topic, Mark o t) <- Map.toList marks])

loadMarks :: FilePath -> IO Marks
loadMarks path =
  (parse <$> BSC.readFile path) `catch` \e ->
    if isDoesNotExistError e then pure Map.empty else throwIO e
  where
    parse content = Map.fromList [m | Just m <- map (entry . words) (lines (BSC.unpack content))]
    entry [topic, o, t] = (\off ts -> (topic, Mark off ts)) <$> readMaybe o <*> readMaybe t
    entry _ = Nothing
