{-# LANGUAGE ForeignFunctionInterface #-}

module ApRelay.Tun (openTun, readPacket, writePacket, ifreqBytes) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BSC
import qualified Data.ByteString.Unsafe as BSU
import Foreign (Ptr, allocaBytes, castPtr, copyBytes, plusPtr)
import Foreign.C.Error (throwErrnoIfMinus1, throwErrnoIfMinus1Retry)
import Foreign.C.String (CString, withCString)
import Foreign.C.Types (CInt (..), CULong (..))
import Data.Word (Word8)
import System.Posix.Types (Fd (..))

foreign import ccall unsafe "fcntl.h open"
  c_open :: CString -> CInt -> IO CInt

foreign import ccall unsafe "sys/ioctl.h ioctl"
  c_ioctl :: CInt -> CULong -> Ptr a -> IO CInt

foreign import ccall safe "unistd.h read"
  c_read :: CInt -> Ptr Word8 -> CInt -> IO CInt

foreign import ccall safe "unistd.h write"
  c_write :: CInt -> Ptr Word8 -> CInt -> IO CInt

tunSetIFF :: CULong
tunSetIFF = 0x400454ca

ifreqBytes :: String -> BS.ByteString
ifreqBytes name = padded 16 (BSC.pack (take 15 name)) <> padded 48 (BS.pack [0x01, 0x10])
  where
    padded n bs = bs <> BS.replicate (n - BS.length bs) 0

oRdwr :: CInt
oRdwr = 2

openTun :: String -> IO Fd
openTun name = do
  fd <- withCString "/dev/net/tun" $ \path ->
    throwErrnoIfMinus1 "open /dev/net/tun" (c_open path oRdwr)
  allocaBytes 64 $ \ptr ->
    BSU.unsafeUseAsCStringLen (ifreqBytes name) $ \(src, len) -> do
      copyBytes ptr (castPtr src) len
      _ <- throwErrnoIfMinus1 "TUNSETIFF" (c_ioctl fd tunSetIFF (ptr :: Ptr Word8))
      pure ()
  pure (Fd fd)

readPacket :: Fd -> IO BS.ByteString
readPacket (Fd fd) = allocaBytes 65535 $ \ptr -> do
  len <- throwErrnoIfMinus1Retry "readPacket" (c_read fd ptr 65535)
  BS.packCStringLen (castPtr ptr, fromIntegral len)

writePacket :: Fd -> BS.ByteString -> IO ()
writePacket (Fd fd) bs =
  BSU.unsafeUseAsCStringLen bs $ \(ptr, len) ->
    go ptr len
  where
    go :: CString -> Int -> IO ()
    go _ 0 = pure ()
    go ptr len = do
      n <- throwErrnoIfMinus1Retry "writePacket" (c_write fd (castPtr ptr) (fromIntegral len))
      go (ptr `plusPtr` fromIntegral n) (len - fromIntegral n)
