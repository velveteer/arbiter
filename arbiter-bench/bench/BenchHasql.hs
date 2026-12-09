
-- | The hasql connects the bench compares, one per transport.
module BenchHasql (hasqlTransports) where

import Arbiter.Hasql (HasqlConnect, toHasqlConnect)
import Data.ByteString (ByteString)
import Data.List.NonEmpty (NonEmpty (..))

import Pqi.Ffi qualified as Ffi
import Pqi.Native qualified as Native

-- | Labelled connects. The first is the libpq transport.
hasqlTransports :: NonEmpty (String, ByteString -> HasqlConnect)
hasqlTransports = ("hasql", toHasqlConnect Ffi.adapter) :| [("hasql-native", toHasqlConnect Native.adapter)]
