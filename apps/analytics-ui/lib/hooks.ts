"use client";

import { useEffect, useMemo, useState } from "react";

import { fetchJson } from "./api-client";
import type { components } from "./api-types";

type ApiSchema = components["schemas"];

export type StageSuccessRate = ApiSchema["StageSuccessRate"];

export type StageErrorBreakdown = ApiSchema["StageErrorBreakdown"];

export type StageDomainFailure = ApiSchema["StageDomainFailure"];

export type StageRecentActivity = ApiSchema["StageRecentActivity"];

export type GraphTripleCount = ApiSchema["GraphTripleCount"];

export type ClassDistribution = ApiSchema["ClassDistribution"];

export type CoreCounts = ApiSchema["CoreCounts"];

export type EnrichmentCoverage = ApiSchema["EnrichmentCoverage"];

export type EntityMentionCount = ApiSchema["EntityMentionCount"];

export type FactorDistributionItem = ApiSchema["FactorDistributionItem"];

export type ClaimFactorDistributions = ApiSchema["ClaimFactorDistributions"];

export type UseAnalyticsResult<T> = {
  data: T | null;
  error: Error | null;
  loading: boolean;
};

function buildEndpoint(
  endpoint: string,
  params?: Record<string, string | number | undefined>
): string {
  if (!params) {
    return endpoint;
  }
  const searchParams = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value === undefined || value === null || value === "") {
      return;
    }
    searchParams.append(key, String(value));
  });
  const query = searchParams.toString();
  return query ? `${endpoint}?${query}` : endpoint;
}

function useAnalyticsData<T>(
  endpoint: string,
  params?: Record<string, string | number | undefined>
): UseAnalyticsResult<T> {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const [loading, setLoading] = useState<boolean>(true);

  const resolvedEndpoint = useMemo(
    () => buildEndpoint(endpoint, params),
    [endpoint, params]
  );

  useEffect(() => {
    let isMounted = true;
    setLoading(true);
    fetchJson<T>(resolvedEndpoint)
      .then((payload) => {
        if (!isMounted) return;
        setData(payload);
        setError(null);
      })
      .catch((err: Error) => {
        if (!isMounted) return;
        setError(err);
        setData(null);
      })
      .finally(() => {
        if (!isMounted) return;
        setLoading(false);
      });

    return () => {
      isMounted = false;
    };
  }, [resolvedEndpoint]);

  return { data, error, loading };
}

export function useStageSuccess(
  params?: Record<string, string | number | undefined>
): UseAnalyticsResult<StageSuccessRate[]> {
  return useAnalyticsData<StageSuccessRate[]>("/metrics/stages/success-rate", params);
}

export function useStageErrors(
  params?: Record<string, string | number | undefined>
): UseAnalyticsResult<StageErrorBreakdown[]> {
  return useAnalyticsData<StageErrorBreakdown[]>("/metrics/stages/error-types", params);
}

export function useStageDomainFailures(
  params?: Record<string, string | number | undefined>
): UseAnalyticsResult<StageDomainFailure[]> {
  return useAnalyticsData<StageDomainFailure[]>("/metrics/stages/domain-failures", params);
}

export function useStageActivity(
  params?: Record<string, string | number | undefined>
): UseAnalyticsResult<StageRecentActivity[]> {
  return useAnalyticsData<StageRecentActivity[]>("/metrics/stages/recent-activity", params);
}

export function useKgTripleStats(): UseAnalyticsResult<GraphTripleCount[]> {
  return useAnalyticsData<GraphTripleCount[]>("/metrics/kg/triple-volume");
}

export function useKgClassDistribution(): UseAnalyticsResult<ClassDistribution[]> {
  return useAnalyticsData<ClassDistribution[]>("/metrics/kg/class-distribution");
}

export function useKgCoreCounts(): UseAnalyticsResult<CoreCounts> {
  return useAnalyticsData<CoreCounts>("/metrics/kg/core-counts");
}

export function useKgEnrichmentCoverage(): UseAnalyticsResult<EnrichmentCoverage> {
  return useAnalyticsData<EnrichmentCoverage>("/metrics/kg/enrichment-coverage");
}

export function useKgEntities(): UseAnalyticsResult<EntityMentionCount[]> {
  return useAnalyticsData<EntityMentionCount[]>("/metrics/kg/entities");
}

export function useKgClaimFactors(): UseAnalyticsResult<ClaimFactorDistributions> {
  return useAnalyticsData<ClaimFactorDistributions>("/metrics/kg/claim-factors");
}
