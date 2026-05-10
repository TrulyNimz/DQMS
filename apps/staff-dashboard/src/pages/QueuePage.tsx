import { useState, useCallback } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { PhoneCall, SkipForward, XCircle, RefreshCw } from "lucide-react";
import type { Token, Queue, WebSocketMessage } from "@dqms/shared-types";
import { api } from "../utils/api";
import { useWebSocket } from "../hooks/useWebSocket";
import clsx from "clsx";

export default function QueuePage() {
  const qc = useQueryClient();
  const [selectedQueueId, setSelectedQueueId] = useState<string | null>(null);

  // Invalidate queue data on WebSocket events
  const handleWsMessage = useCallback(
    (msg: WebSocketMessage) => {
      if (
        ["TOKEN_CALLED", "TOKEN_ISSUED", "TOKEN_NO_SHOW", "QUEUE_STATUS"].includes(
          msg.type
        )
      ) {
        qc.invalidateQueries({ queryKey: ["queue-tokens"] });
        qc.invalidateQueries({ queryKey: ["queues"] });
      }
    },
    [qc]
  );

  useWebSocket(handleWsMessage);

  const { data: queues, isLoading: queuesLoading } = useQuery<Queue[]>({
    queryKey: ["queues"],
    queryFn: () => api.get<Queue[]>("/queues"),
    refetchInterval: 30_000,
  });

  const currentQueue = selectedQueueId ?? queues?.[0]?.id ?? null;

  const { data: tokens, isLoading: tokensLoading } = useQuery<Token[]>({
    queryKey: ["queue-tokens", currentQueue],
    queryFn: () =>
      currentQueue ? api.get<Token[]>(`/queues/${currentQueue}/tokens`) : [],
    enabled: !!currentQueue,
    refetchInterval: 15_000,
  });

  const callNext = useMutation({
    mutationFn: () => api.post(`/queues/${currentQueue}/next`, {}),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["queue-tokens"] }),
  });

  const updateToken = useMutation({
    mutationFn: ({ tokenId, status }: { tokenId: string; status: string }) =>
      api.patch(`/tokens/${tokenId}`, { status }),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["queue-tokens"] }),
  });

  const waitingTokens = tokens?.filter((t) => t.status === "WAITING") ?? [];
  const calledToken = tokens?.find((t) => t.status === "CALLED");

  return (
    <div className="p-6 space-y-6">
      <div className="flex items-center justify-between">
        <h1 className="text-xl font-semibold text-gray-900">Queue Management</h1>
        <button
          onClick={() => qc.invalidateQueries()}
          className="flex items-center gap-1.5 text-sm text-gray-500 hover:text-gray-700"
        >
          <RefreshCw size={14} />
          Refresh
        </button>
      </div>

      {/* Queue selector */}
      {queues && queues.length > 1 && (
        <div className="flex gap-2 flex-wrap">
          {queues.map((q) => (
            <button
              key={q.id}
              onClick={() => setSelectedQueueId(q.id)}
              className={clsx(
                "px-3 py-1.5 rounded-full text-sm font-medium transition-colors",
                (selectedQueueId ?? queues[0]?.id) === q.id
                  ? "bg-blue-600 text-white"
                  : "bg-white border border-gray-200 text-gray-600 hover:border-blue-300"
              )}
            >
              {q.name}
              {q.waitingCount !== undefined && (
                <span className="ml-1.5 text-xs opacity-70">({q.waitingCount})</span>
              )}
            </button>
          ))}
        </div>
      )}

      <div className="grid grid-cols-3 gap-4">
        {/* Currently serving */}
        <div className="col-span-1 bg-white rounded-xl border border-gray-200 p-5">
          <p className="text-xs font-medium text-gray-500 uppercase tracking-wider mb-3">
            Now Serving
          </p>
          {calledToken ? (
            <div className="space-y-3">
              <p className="text-4xl font-bold text-blue-600">
                {calledToken.tokenNumber}
              </p>
              <p className="text-sm text-gray-500">
                Channel: {calledToken.channel}
              </p>
              <div className="flex gap-2 pt-2">
                <button
                  onClick={() =>
                    updateToken.mutate({ tokenId: calledToken.id, status: "SERVED" })
                  }
                  className="flex-1 bg-green-600 text-white rounded-lg py-2 text-sm font-medium hover:bg-green-700"
                >
                  Complete
                </button>
                <button
                  onClick={() =>
                    updateToken.mutate({
                      tokenId: calledToken.id,
                      status: "NO_SHOW",
                    })
                  }
                  className="flex items-center gap-1 px-3 py-2 border border-gray-200 rounded-lg text-sm text-gray-600 hover:bg-gray-50"
                >
                  <XCircle size={14} />
                  No-show
                </button>
              </div>
            </div>
          ) : (
            <p className="text-gray-400 text-sm">No token called</p>
          )}

          <button
            onClick={() => callNext.mutate()}
            disabled={callNext.isPending || waitingTokens.length === 0}
            className="mt-4 w-full flex items-center justify-center gap-2 bg-blue-600 text-white rounded-lg py-2.5 text-sm font-medium hover:bg-blue-700 disabled:opacity-50 transition-colors"
          >
            <PhoneCall size={14} />
            Call Next
          </button>
        </div>

        {/* Queue list */}
        <div className="col-span-2 bg-white rounded-xl border border-gray-200">
          <div className="px-5 py-4 border-b border-gray-100 flex items-center justify-between">
            <p className="text-sm font-medium text-gray-900">
              Waiting ({waitingTokens.length})
            </p>
          </div>

          {tokensLoading ? (
            <div className="p-8 text-center text-gray-400 text-sm">Loading...</div>
          ) : waitingTokens.length === 0 ? (
            <div className="p-8 text-center text-gray-400 text-sm">
              Queue is empty
            </div>
          ) : (
            <ul className="divide-y divide-gray-50">
              {waitingTokens.slice(0, 20).map((token, i) => (
                <li
                  key={token.id}
                  className="flex items-center justify-between px-5 py-3 hover:bg-gray-50"
                >
                  <div className="flex items-center gap-3">
                    <span className="text-xs text-gray-400 w-5">{i + 1}</span>
                    <span className="font-semibold text-gray-900">
                      {token.tokenNumber}
                    </span>
                    <span className="text-xs text-gray-400">{token.channel}</span>
                    {token.priorityScore > 5000 && (
                      <span className="text-xs bg-red-100 text-red-600 px-1.5 py-0.5 rounded font-medium">
                        Priority
                      </span>
                    )}
                  </div>
                  <div className="flex items-center gap-2">
                    {token.estimatedWaitMinutes !== undefined && (
                      <span className="text-xs text-gray-400">
                        ~{token.estimatedWaitMinutes}m
                      </span>
                    )}
                    <button
                      onClick={() =>
                        updateToken.mutate({
                          tokenId: token.id,
                          status: "CANCELLED",
                        })
                      }
                      className="text-gray-300 hover:text-gray-500 transition-colors"
                      title="Cancel token"
                    >
                      <SkipForward size={14} />
                    </button>
                  </div>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </div>
  );
}
