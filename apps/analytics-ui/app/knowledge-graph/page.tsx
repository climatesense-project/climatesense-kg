"use client";

import { Database, FileCheckIcon, FileIcon, StarIcon } from "lucide-react";

import { MetricProgress } from "@/components/charts/metric-progress";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import {
  useKgClassDistribution,
  useKgClaimFactors,
  useKgCoreCounts,
  useKgEntities,
  useKgTripleStats,
} from "@/lib/hooks";
import type { EntityMentionCount, FactorDistributionItem } from "@/lib/hooks";

export default function KnowledgeGraphPage() {
  const { data: tripleStats, loading: tripleLoading } = useKgTripleStats();
  const { data: classDistribution, loading: classLoading } =
    useKgClassDistribution();
  const { data: coreCounts, loading: coreCountsLoading } = useKgCoreCounts();
  const { data: entities, loading: entitiesLoading } = useKgEntities();
  const dbpediaEntities =
    entities?.filter((row) => row.graph?.endsWith("dbpedia-enricher")) ?? [];
  const wikidataEntities =
    entities?.filter((row) => row.graph?.endsWith("wikidata-enricher")) ?? [];
  const { data: claimFactors, loading: factorsLoading } = useKgClaimFactors();

  const totalTriples =
    tripleStats?.reduce((acc, row) => acc + row.triple_count, 0) ?? 0;
  const namedGraphs = tripleStats?.length ?? 0;

  const tripleItems: FactorDistributionItem[] = (tripleStats ?? []).map(
    (row) => ({
      value: row.graph ?? "default",
      label: row.graph ?? "default",
      count: row.triple_count,
    })
  );
  const classItems: FactorDistributionItem[] = (classDistribution ?? []).map(
    (row) => ({
      value: row.class_uri ?? "unknown",
      label: row.class_uri ?? "unknown",
      count: row.count,
    })
  );

  return (
    <div className="space-y-6">
      <section className="space-y-2">
        <h1 className="text-3xl font-semibold tracking-tight">
          Knowledge Graph Analytics
        </h1>
        <p className="text-muted-foreground">
          Overview of Knowledge Graph statistics and enrichment coverage.
        </p>
      </section>

      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <Card>
          <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-2">
            <CardTitle className="text-sm font-medium">Total triples</CardTitle>
            <Database className="h-4 w-4 text-primary" />
          </CardHeader>
          <CardContent>
            {tripleLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold">
                {totalTriples.toLocaleString()}
              </div>
            )}
            <CardDescription>
              Summed across {namedGraphs.toLocaleString()} named graphs
            </CardDescription>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-2">
            <CardTitle className="text-sm font-medium">Total claims</CardTitle>
            <FileIcon className="h-4 w-4 text-primary" />
          </CardHeader>
          <CardContent>
            {coreCountsLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold">
                {coreCounts?.total_claims.toLocaleString() ?? "0"}
              </div>
            )}
            <CardDescription>Unique claims in the KG</CardDescription>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-2">
            <CardTitle className="text-sm font-medium">Claim reviews</CardTitle>
            <FileCheckIcon className="h-4 w-4 text-primary" />
          </CardHeader>
          <CardContent>
            {coreCountsLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold">
                {coreCounts?.total_claim_reviews.toLocaleString() ?? "0"}
              </div>
            )}
            <CardDescription>Total reviews linked to claims</CardDescription>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-2">
            <CardTitle className="text-sm font-medium">Total ratings</CardTitle>
            <StarIcon className="h-4 w-4 text-primary" />
          </CardHeader>
          <CardContent>
            {coreCountsLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold">
                {coreCounts?.total_ratings.toLocaleString() ?? "0"}
              </div>
            )}
            <CardDescription>Ratings associated with reviews</CardDescription>
          </CardContent>
        </Card>
      </div>

      <section className="grid gap-4 lg:grid-cols-3">
        <DistributionCard
          title="Claim sentiment split"
          description="Distribution of sentiment-enriched claims"
          items={claimFactors?.sentiment ?? []}
          loading={factorsLoading}
          emptyText="No sentiment enrichment data available."
        />
        <DistributionCard
          title="Political leaning split"
          description="Claims grouped by inferred political leaning"
          items={claimFactors?.political_leaning ?? []}
          loading={factorsLoading}
          emptyText="No political leaning data available."
        />
        <DistributionCard
          title="Climate relatedness"
          description="Claims flagged by the climate relevance classifier"
          items={claimFactors?.climate_related ?? []}
          loading={factorsLoading}
          emptyText="No climate relatedness data available."
        />
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <DistributionCard
          title="Triple volume by graph"
          description="Top named graphs ranked by triple count"
          items={tripleItems}
          loading={tripleLoading}
          emptyText="No triple statistics available."
        />
        <DistributionCard
          title="Class distribution"
          description="Most frequent RDF classes in the KG"
          items={classItems}
          loading={classLoading}
          emptyText="No class data available."
        />
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <DistributionCard
          title="Top emotions"
          description="Most common emotion assignments from enrichment"
          items={claimFactors?.emotion ?? []}
          loading={factorsLoading}
          emptyText="No emotion data available."
        />
        <Card>
          <CardHeader>
            <CardTitle>Conspiracy references</CardTitle>
            <CardDescription>
              Claims mentioning or promoting conspiracy topics
            </CardDescription>
          </CardHeader>
          <CardContent>
            <div className="grid gap-4 md:grid-cols-2">
              <div className="space-y-2">
                <h4 className="text-sm font-medium">Mentioned</h4>
                <DistributionList
                  items={claimFactors?.conspiracies_mentioned ?? []}
                  loading={factorsLoading}
                  emptyText="No conspiracies mentioned."
                />
              </div>
              <div className="space-y-2">
                <h4 className="text-sm font-medium">Promoted</h4>
                <DistributionList
                  items={claimFactors?.conspiracies_promoted ?? []}
                  loading={factorsLoading}
                  emptyText="No conspiracies promoted."
                />
              </div>
            </div>
          </CardContent>
        </Card>
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <DistributionCard
          title="Top tropes"
          description="Most common narrative tropes detected in claims"
          items={claimFactors?.tropes ?? []}
          loading={factorsLoading}
          emptyText="No trope enrichment data available."
        />
        <DistributionCard
          title="Persuasion techniques"
          description="Detected persuasive techniques within claim language"
          items={claimFactors?.persuasion_techniques ?? []}
          loading={factorsLoading}
          emptyText="No persuasion technique data available."
        />
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <EntityTableCard
          title="Top DBpedia entities"
          description="Most frequently mentioned DBpedia entities in claims and reviews"
          rows={dbpediaEntities}
          loading={entitiesLoading}
        />
        <EntityTableCard
          title="Top Wikidata entities"
          description="Most frequently mentioned Wikidata entities in claims and reviews"
          rows={wikidataEntities}
          loading={entitiesLoading}
        />
      </section>
    </div>
  );
}

function DistributionList({
  items,
  loading,
  emptyText,
  limit = 10,
}: {
  items: FactorDistributionItem[];
  loading: boolean;
  emptyText: string;
  limit?: number;
}) {
  const max = items[0]?.count || 1;

  if (loading) {
    return <Skeleton className="h-48 w-full" />;
  }
  if (items.length === 0) {
    return <p className="text-sm text-muted-foreground">{emptyText}</p>;
  }
  return (
    <>
      {items.slice(0, limit).map((item) => (
        <div key={item.value} className="space-y-1">
          <div className="flex items-center justify-between text-sm">
            <span className="truncate" title={item.label}>
              {item.label}
            </span>
            <span className="font-medium">{item.count.toLocaleString()}</span>
          </div>
          <MetricProgress value={item.count} max={max} />
        </div>
      ))}
    </>
  );
}

function DistributionCard({
  title,
  description,
  items,
  loading,
  emptyText,
  limit = 10,
}: {
  title: string;
  description: string;
  items: FactorDistributionItem[];
  loading: boolean;
  emptyText: string;
  limit?: number;
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>{title}</CardTitle>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent className="space-y-3">
        <DistributionList
          items={items}
          loading={loading}
          emptyText={emptyText}
          limit={limit}
        />
      </CardContent>
    </Card>
  );
}

function EntityTableCard({
  title,
  description,
  rows,
  loading,
}: {
  title: string;
  description: string;
  rows: EntityMentionCount[];
  loading: boolean;
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>{title}</CardTitle>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-48 w-full" />
        ) : rows.length > 0 ? (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Entity</TableHead>
                <TableHead className="text-right">Mentions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.slice(0, 10).map((row) => (
                <TableRow key={row.entity_uri ?? "unknown"}>
                  <TableCell
                    className="truncate"
                    title={row.entity_uri ?? "unknown"}
                  >
                    {row.entity_uri?.startsWith("http") ? (
                      <a
                        href={row.entity_uri}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="hover:underline"
                      >
                        {row.entity_uri}
                      </a>
                    ) : (
                      row.entity_uri ?? "unknown"
                    )}
                  </TableCell>
                  <TableCell className="text-right">
                    {row.mentions.toLocaleString()}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        ) : (
          <p className="text-sm text-muted-foreground">
            No entity statistics captured.
          </p>
        )}
      </CardContent>
    </Card>
  );
}
