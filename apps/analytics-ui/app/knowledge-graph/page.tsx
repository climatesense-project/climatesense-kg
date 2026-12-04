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
import type { EntityMentionCount } from "@/lib/hooks";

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
  const sentimentItems = claimFactors?.sentiment ?? [];
  const leaningItems = claimFactors?.political_leaning ?? [];
  const climateRelatedData = claimFactors?.climate_related ?? [];
  const emotionItems = claimFactors?.emotion ?? [];
  const tropeItems = claimFactors?.tropes ?? [];
  const persuasionItems = claimFactors?.persuasion_techniques ?? [];
  const mentionedItems = claimFactors?.conspiracies_mentioned ?? [];
  const promotedItems = claimFactors?.conspiracies_promoted ?? [];

  const sentimentTotal = sentimentItems.reduce(
    (acc, item) => acc + item.count,
    0
  );
  const leaningTotal = leaningItems.reduce((acc, item) => acc + item.count, 0);
  const climateRelatedTotal = climateRelatedData.reduce(
    (acc, item) => acc + item.count,
    0
  );
  const emotionMax = emotionItems.length > 0 ? emotionItems[0].count : 0;
  const tropeMax = tropeItems.length > 0 ? tropeItems[0].count : 0;
  const persuasionMax =
    persuasionItems.length > 0 ? persuasionItems[0].count : 0;
  const mentionedMax = mentionedItems.length > 0 ? mentionedItems[0].count : 0;
  const promotedMax = promotedItems.length > 0 ? promotedItems[0].count : 0;
  const conspiracyFactors =
    mentionedItems.length > 0 || promotedItems.length > 0
      ? claimFactors
      : null;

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
        <Card>
          <CardHeader>
            <CardTitle>Claim sentiment split</CardTitle>
            <CardDescription>
              Distribution of sentiment-enriched claims
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {factorsLoading ? (
              <Skeleton className="h-24 w-full" />
            ) : sentimentItems.length > 0 ? (
              sentimentItems.map((item) => (
                <MetricProgress
                  key={item.value}
                  label={`${item.label} (${item.count.toLocaleString()})`}
                  value={item.count}
                  max={sentimentTotal || 1}
                  showRatio
                />
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No sentiment enrichment data available.
              </p>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Political leaning split</CardTitle>
            <CardDescription>
              Claims grouped by inferred political leaning
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {factorsLoading ? (
              <Skeleton className="h-24 w-full" />
            ) : leaningItems.length > 0 ? (
              leaningItems.map((item) => (
                <MetricProgress
                  key={item.value}
                  label={`${item.label} (${item.count.toLocaleString()})`}
                  value={item.count}
                  max={leaningTotal || 1}
                  showRatio
                />
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No political leaning data available.
              </p>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Climate relatedness</CardTitle>
            <CardDescription>
              Claims flagged by the climate relevance classifier
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {factorsLoading ? (
              <Skeleton className="h-24 w-full" />
            ) : climateRelatedData.length > 0 ? (
              climateRelatedData.map((item) => (
                <MetricProgress
                  key={item.value}
                  label={`${item.label} (${item.count.toLocaleString()})`}
                  value={item.count}
                  max={climateRelatedTotal || 1}
                  showRatio
                />
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No climate relatedness data available.
              </p>
            )}
          </CardContent>
        </Card>
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader>
            <CardTitle>Triple volume by graph</CardTitle>
            <CardDescription>
              Top named graphs ranked by triple count
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {tripleLoading ? (
              <Skeleton className="h-48 w-full" />
            ) : tripleStats && tripleStats.length > 0 ? (
              tripleStats.map((row) => (
                <div key={row.graph ?? "default"} className="space-y-1">
                  <div className="flex items-center justify-between text-sm">
                    <span className="truncate" title={row.graph ?? "default"}>
                      {row.graph ?? "default"}
                    </span>
                    <span className="font-medium">
                      {row.triple_count.toLocaleString()}
                    </span>
                  </div>
                  <MetricProgress
                    value={row.triple_count}
                    max={totalTriples}
                    showRatio
                  />
                </div>
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No triple statistics available.
              </p>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Class distribution</CardTitle>
            <CardDescription>
              Most frequent RDF classes in the KG
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {classLoading ? (
              <Skeleton className="h-48 w-full" />
            ) : classDistribution && classDistribution.length > 0 ? (
              classDistribution.slice(0, 10).map((row) => (
                <div key={row.class_uri ?? "unknown"} className="space-y-1">
                  <div className="flex items-center justify-between text-sm">
                    <span
                      className="truncate"
                      title={row.class_uri ?? "unknown"}
                    >
                      {row.class_uri ?? "unknown"}
                    </span>
                    <span className="font-medium">
                      {row.count.toLocaleString()}
                    </span>
                  </div>
                  <MetricProgress
                    value={row.count}
                    max={classDistribution[0]?.count ?? 1}
                  />
                </div>
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No class data available.
              </p>
            )}
          </CardContent>
        </Card>
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader>
            <CardTitle>Top emotions</CardTitle>
            <CardDescription>
              Most common emotion assignments from enrichment
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {factorsLoading ? (
              <Skeleton className="h-48 w-full" />
            ) : emotionItems.length > 0 ? (
              emotionItems.slice(0, 10).map((item) => (
                <div key={item.value} className="space-y-1">
                  <div className="flex items-center justify-between text-sm">
                    <span>{item.label}</span>
                    <span className="font-medium">
                      {item.count.toLocaleString()}
                    </span>
                  </div>
                  <MetricProgress
                    value={item.count}
                    max={emotionMax || 1}
                  />
                </div>
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No emotion data available.
              </p>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Conspiracy references</CardTitle>
            <CardDescription>
              Claims mentioning or promoting conspiracy topics
            </CardDescription>
          </CardHeader>
          <CardContent>
            {factorsLoading ? (
              <Skeleton className="h-48 w-full" />
            ) : conspiracyFactors ? (
              <div className="grid gap-4 md:grid-cols-2">
                <div className="space-y-2">
                  <h4 className="text-sm font-medium">Mentioned</h4>
                  {mentionedItems.length > 0 ? (
                    mentionedItems.slice(0, 10)
                      .map((item) => (
                        <div key={`mentioned-${item.value}`} className="space-y-1">
                          <div className="flex items-center justify-between text-sm">
                            <span>{item.label}</span>
                            <span className="font-medium">
                              {item.count.toLocaleString()}
                            </span>
                          </div>
                          <MetricProgress
                            value={item.count}
                            max={mentionedMax || 1}
                          />
                        </div>
                      ))
                  ) : (
                    <p className="text-sm text-muted-foreground">
                      No conspiracies mentioned.
                    </p>
                  )}
                </div>
                <div className="space-y-2">
                  <h4 className="text-sm font-medium">Promoted</h4>
                  {promotedItems.length > 0 ? (
                    promotedItems.slice(0, 10)
                      .map((item) => (
                        <div key={`promoted-${item.value}`} className="space-y-1">
                          <div className="flex items-center justify-between text-sm">
                            <span>{item.label}</span>
                            <span className="font-medium">
                              {item.count.toLocaleString()}
                            </span>
                          </div>
                          <MetricProgress
                            value={item.count}
                            max={promotedMax || 1}
                          />
                        </div>
                      ))
                  ) : (
                    <p className="text-sm text-muted-foreground">
                      No conspiracies promoted.
                    </p>
                  )}
                </div>
              </div>
            ) : claimFactors ? (
              <p className="text-sm text-muted-foreground">
                No conspiracy enrichment data available.
              </p>
            ) : (
              <p className="text-sm text-muted-foreground">
                Conspiracy enrichment results unavailable.
              </p>
            )}
          </CardContent>
        </Card>
      </section>

      <section className="grid gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader>
            <CardTitle>Top tropes</CardTitle>
            <CardDescription>
              Most common narrative tropes detected in claims
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {factorsLoading ? (
              <Skeleton className="h-48 w-full" />
            ) : tropeItems.length > 0 ? (
              tropeItems.slice(0, 10).map((item) => (
                <div key={item.value} className="space-y-1">
                  <div className="flex items-center justify-between text-sm">
                    <span>{item.label}</span>
                    <span className="font-medium">
                      {item.count.toLocaleString()}
                    </span>
                  </div>
                  <MetricProgress value={item.count} max={tropeMax || 1} />
                </div>
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No trope enrichment data available.
              </p>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Persuasion techniques</CardTitle>
            <CardDescription>
              Detected persuasive techniques within claim language
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            {factorsLoading ? (
              <Skeleton className="h-48 w-full" />
            ) : persuasionItems.length > 0 ? (
              persuasionItems.slice(0, 10).map((item) => (
                <div key={item.value} className="space-y-1">
                  <div className="flex items-center justify-between text-sm">
                    <span>{item.label}</span>
                    <span className="font-medium">
                      {item.count.toLocaleString()}
                    </span>
                  </div>
                  <MetricProgress value={item.count} max={persuasionMax || 1} />
                </div>
              ))
            ) : (
              <p className="text-sm text-muted-foreground">
                No persuasion technique data available.
              </p>
            )}
          </CardContent>
        </Card>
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
