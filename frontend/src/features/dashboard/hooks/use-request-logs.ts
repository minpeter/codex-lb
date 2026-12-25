import { keepPreviousData, useQuery } from "@tanstack/react-query";
import {
  parseAsInteger,
  parseAsNativeArrayOf,
  parseAsString,
  parseAsStringLiteral,
  useQueryStates,
} from "nuqs";
import { useCallback, useMemo } from "react";

import {
  getRequestLogOptions,
  getRequestLogs,
  type RequestLogFacetFilters,
  type RequestLogsListFilters,
} from "@/features/dashboard/api";
import { FilterStateSchema, type FilterState } from "@/features/dashboard/schemas";

const DEFAULT_FILTER_STATE: FilterState = {
  search: "",
  timeframe: "all",
  accountIds: [],
  apiKeyIds: [],
  modelOptions: [],
  statuses: [],
  conversationId: null,
  limit: 25,
  offset: 0,
};

const REQUEST_LOG_TIMEFRAME_VALUES = ["all", "1h", "24h", "7d"] as const;

const requestLogQueryParsers = {
  search: parseAsString.withDefault(DEFAULT_FILTER_STATE.search),
  timeframe: parseAsStringLiteral(REQUEST_LOG_TIMEFRAME_VALUES).withDefault(
    DEFAULT_FILTER_STATE.timeframe,
  ),
  accountId: parseAsNativeArrayOf(parseAsString).withDefault([]),
  apiKeyId: parseAsNativeArrayOf(parseAsString).withDefault([]),
  modelOption: parseAsNativeArrayOf(parseAsString).withDefault([]),
  status: parseAsNativeArrayOf(parseAsString).withDefault([]),
  conversationId: parseAsString,
  limit: parseAsInteger.withDefault(DEFAULT_FILTER_STATE.limit),
  offset: parseAsInteger.withDefault(DEFAULT_FILTER_STATE.offset),
};

export function requestLogFiltersApplied(filters: FilterState): boolean {
  return (
    filters.search.trim() !== "" ||
    filters.timeframe !== DEFAULT_FILTER_STATE.timeframe ||
    filters.accountIds.length > 0 ||
    filters.apiKeyIds.length > 0 ||
    filters.modelOptions.length > 0 ||
    filters.statuses.length > 0 ||
    Boolean(filters.conversationId)
  );
}

export type UseRequestLogsOptions = {
  enabled?: boolean;
};

export function useRequestLogs(options: UseRequestLogsOptions = {}) {
  const enabled = options.enabled ?? true;
  const [queryFilters, setQueryFilters] = useQueryStates(requestLogQueryParsers, {
    clearOnDefault: true,
  });

  const filters = useMemo<FilterState>(() => {
    const candidate = {
      search: queryFilters.search,
      timeframe: queryFilters.timeframe,
      accountIds: queryFilters.accountId,
      apiKeyIds: queryFilters.apiKeyId,
      modelOptions: queryFilters.modelOption,
      statuses: queryFilters.status,
      conversationId: queryFilters.conversationId || null,
      limit: queryFilters.limit,
      offset: queryFilters.offset,
    };
    const parsed = FilterStateSchema.safeParse(candidate);
    return parsed.success ? parsed.data : DEFAULT_FILTER_STATE;
  }, [queryFilters]);
  const filtersApplied = requestLogFiltersApplied(filters);
  const timeframe = filters.timeframe === "all" ? undefined : filters.timeframe;
  const listFilters = useMemo<RequestLogsListFilters>(
    () => ({
      search: filters.search || undefined,
      limit: filters.limit,
      offset: filters.offset,
      accountIds: filters.accountIds,
      apiKeyIds: filters.apiKeyIds,
      statuses: filters.statuses,
      modelOptions: filters.modelOptions,
      timeframe,
      conversationId: filters.conversationId ?? undefined,
    }),
    [filters, timeframe],
  );
  const facetFilters = useMemo<RequestLogFacetFilters>(
    () => ({
      timeframe,
      accountIds: filters.accountIds,
      apiKeyIds: filters.apiKeyIds,
      modelOptions: filters.modelOptions,
    }),
    [filters.accountIds, filters.apiKeyIds, filters.modelOptions, timeframe],
  );

  const {
    data: logsResult,
    error: logsError,
    isFetching: logsIsFetching,
    isLoading: logsIsLoading,
    isPending: logsIsPending,
    isPlaceholderData: logsIsPlaceholderData,
    isSuccess: logsIsSuccess,
    refetch: refetchLogs,
  } = useQuery({
    queryKey: ["dashboard", "request-logs", listFilters],
    queryFn: async () => ({
      page: await getRequestLogs(listFilters),
      filtersApplied,
    }),
    enabled,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    refetchOnWindowFocus: true,
    placeholderData: keepPreviousData,
  });
  const logsData = logsResult?.page;
  const emptyStateFiltersApplied =
    filtersApplied || (logsIsPlaceholderData && Boolean(logsResult?.filtersApplied));
  const logsQuery = {
    data: logsData,
    error: logsError,
    isFetching: logsIsFetching,
    isLoading: logsIsLoading,
    isPending: logsIsPending,
    isPlaceholderData: logsIsPlaceholderData,
    isSuccess: logsIsSuccess,
    refetch: refetchLogs,
  };

  const {
    data: optionsData,
    error: optionsError,
    isFetching: optionsIsFetching,
    isLoading: optionsIsLoading,
    isPending: optionsIsPending,
    isSuccess: optionsIsSuccess,
    refetch: refetchOptions,
  } = useQuery({
    queryKey: ["dashboard", "request-log-options", facetFilters],
    queryFn: () => getRequestLogOptions(facetFilters),
    enabled,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    refetchOnWindowFocus: true,
  });
  const optionsQuery = {
    data: optionsData,
    error: optionsError,
    isFetching: optionsIsFetching,
    isLoading: optionsIsLoading,
    isPending: optionsIsPending,
    isSuccess: optionsIsSuccess,
    refetch: refetchOptions,
  };

  const updateFilters = useCallback(
    (patch: Partial<FilterState>) => {
      const next: Partial<{
        search: string | null;
        timeframe: FilterState["timeframe"] | null;
        accountId: string[] | null;
        apiKeyId: string[] | null;
        modelOption: string[] | null;
        status: string[] | null;
        conversationId: string | null;
        limit: number | null;
        offset: number | null;
      }> = {};
      if (patch.search !== undefined) {
        next.search = patch.search;
      }
      if (patch.timeframe !== undefined) {
        next.timeframe = patch.timeframe;
      }
      if (patch.accountIds !== undefined) {
        next.accountId = patch.accountIds;
      }
      if (patch.apiKeyIds !== undefined) {
        next.apiKeyId = patch.apiKeyIds;
      }
      if (patch.modelOptions !== undefined) {
        next.modelOption = patch.modelOptions;
      }
      if (patch.statuses !== undefined) {
        next.status = patch.statuses;
      }
      if (patch.conversationId !== undefined) {
        next.conversationId = patch.conversationId || null;
      }
      if (patch.limit !== undefined) {
        next.limit = patch.limit;
      }
      if (patch.offset !== undefined) {
        next.offset = patch.offset;
      }
      void setQueryFilters(next);
    },
    [setQueryFilters],
  );

  return {
    filters,
    listFilters,
    facetFilters,
    emptyStateFiltersApplied,
    logsQuery,
    optionsQuery,
    updateFilters,
  };
}
