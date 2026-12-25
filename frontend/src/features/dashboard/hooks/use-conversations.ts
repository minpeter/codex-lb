import { keepPreviousData, useQuery } from "@tanstack/react-query";
import {
  parseAsInteger,
  parseAsString,
  parseAsStringLiteral,
  useQueryStates,
} from "nuqs";
import { useCallback, useMemo } from "react";

import { getConversations, type ConversationListFilters } from "@/features/dashboard/api";
import {
  DEFAULT_CONVERSATION_TIMEFRAME,
  ConversationFilterStateSchema,
  type ConversationFilterState,
} from "@/features/dashboard/schemas";

const DEFAULT_CONVERSATION_FILTER_STATE: ConversationFilterState = {
  search: "",
  limit: 25,
  offset: 0,
  timeframe: DEFAULT_CONVERSATION_TIMEFRAME,
};

const CONVERSATION_TIMEFRAME_VALUES = ["1d", "7d", "30d"] as const;

const conversationQueryParsers = {
  conversationSearch: parseAsString.withDefault(DEFAULT_CONVERSATION_FILTER_STATE.search),
  conversationLimit: parseAsInteger.withDefault(DEFAULT_CONVERSATION_FILTER_STATE.limit),
  conversationOffset: parseAsInteger.withDefault(DEFAULT_CONVERSATION_FILTER_STATE.offset),
  conversationTimeframe: parseAsStringLiteral(CONVERSATION_TIMEFRAME_VALUES).withDefault(
    DEFAULT_CONVERSATION_TIMEFRAME,
  ),
};

export type UseConversationsOptions = {
  enabled?: boolean;
};

export function useConversations(options: UseConversationsOptions = {}) {
  const enabled = options.enabled ?? true;
  const [queryFilters, setQueryFilters] = useQueryStates(conversationQueryParsers, {
    clearOnDefault: true,
  });

  const filters = useMemo<ConversationFilterState>(() => {
    const candidate = {
      search: queryFilters.conversationSearch,
      limit: queryFilters.conversationLimit,
      offset: queryFilters.conversationOffset,
      timeframe: queryFilters.conversationTimeframe,
    };
    const parsed = ConversationFilterStateSchema.safeParse(candidate);
    return parsed.success ? parsed.data : DEFAULT_CONVERSATION_FILTER_STATE;
  }, [queryFilters]);

  const listFilters = useMemo<ConversationListFilters>(
    () => ({
      search: filters.search || undefined,
      limit: filters.limit,
      offset: filters.offset,
      timeframe: filters.timeframe,
    }),
    [filters],
  );

  const conversationQueryKey = useMemo(
    () => ({
      search: filters.search || undefined,
      limit: filters.limit,
      offset: filters.offset,
      timeframe: filters.timeframe,
    }),
    [filters],
  );

  const {
    data,
    error,
    isFetching,
    isLoading,
    isPending,
    isSuccess,
    refetch,
  } = useQuery({
    queryKey: ["dashboard", "conversations", conversationQueryKey],
    queryFn: () => getConversations(listFilters),
    enabled,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    refetchOnWindowFocus: true,
    placeholderData: keepPreviousData,
  });

  const conversationsQuery = {
    data,
    error,
    isFetching,
    isLoading,
    isPending,
    isSuccess,
    refetch,
  };

  const updateFilters = useCallback(
    (patch: Partial<ConversationFilterState>) => {
      const next: Partial<{
        conversationSearch: string | null;
        conversationLimit: number | null;
        conversationOffset: number | null;
        conversationTimeframe: ConversationFilterState["timeframe"] | null;
      }> = {};
      if (patch.search !== undefined) {
        next.conversationSearch = patch.search;
      }
      if (patch.limit !== undefined) {
        next.conversationLimit = patch.limit;
      }
      if (patch.offset !== undefined) {
        next.conversationOffset = patch.offset;
      }
      if (patch.timeframe !== undefined) {
        next.conversationTimeframe = patch.timeframe;
      }
      void setQueryFilters(next);
    },
    [setQueryFilters],
  );

  return {
    filters,
    listFilters,
    conversationsQuery,
    updateFilters,
  };
}

export type UseConversationsResult = ReturnType<typeof useConversations>;
