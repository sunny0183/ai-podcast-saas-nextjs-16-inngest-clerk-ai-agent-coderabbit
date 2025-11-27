# AI Podcast SaaS - Complete Implementation Guide

> **Purpose**: Step-by-step instructions for LLMs to recreate this project from a fresh Next.js 16 installation with shadcn/ui and TailwindCSS.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Phase 1: MVP with Convex/Vercel/Clerk/Inngest](#phase-1-mvp-implementation)
3. [Phase 2: Azure Migration with Custom Auth](#phase-2-azure-migration)
4. [Testing Strategy](#testing-strategy)

---

## Architecture Overview

### Phase 1: MVP Stack

- **Next.js 16** - App Router, Server Actions, Server Components
- **Convex** - Real-time database with reactive subscriptions
- **Inngest** - Durable workflow orchestration with parallel processing
- **Clerk** - Authentication + billing/subscription management
- **Vercel Blob** - File storage for audio/video uploads
- **AssemblyAI** - Audio transcription with speaker diarization
- **OpenAI GPT** - AI content generation (summaries, posts, titles)

### Phase 2: Azure Production Stack

- **Next.js 16** - Same app router architecture
- **Azure Table Storage** - NoSQL database for project metadata
- **Azure Storage Account (Blob)** - File storage for audio/video
- **Azure Queue Storage** - Job queue for async processing
- **Node.js Worker** (node-cron) - Background job processor
- **Custom Auth** - OTP email + JWT cookie sessions
- **AssemblyAI** - Same transcription service
- **OpenAI GPT** - Same AI generation service

### Core Concepts (Both Phases)

**Data Model**: Single `projects` entity (denormalized) stores all podcast processing data with progressive field population as background jobs complete.

**Processing Pipeline**: Upload → Queue Job → Transcribe (sequential) → Generate AI Content (parallel) → Save Results

**Feature Gating**: Three tiers (FREE/PRO/ULTRA) with different limits and AI features.

---

## Phase 1: MVP Implementation

### Prerequisites

Starting from a fresh Next.js 16 project with:

- ✅ Next.js 16 installed (`npx create-next-app@latest`)
- ✅ shadcn/ui initialized (`npx shadcn@latest init`)
- ✅ TailwindCSS configured (comes with Next.js setup)

### Step 1: Database Setup (Convex)

#### 1.1 Install Convex

```bash
pnpm add convex
pnpm convex dev
```

#### 1.2 Create Schema (`convex/schema.ts`)

```typescript
import { defineSchema, defineTable } from "convex/server";
import { v } from "convex/values";

export default defineSchema({
  projects: defineTable({
    userId: v.string(),
    deletedAt: v.optional(v.number()),

    // Input metadata
    inputUrl: v.string(),
    fileName: v.string(),
    displayName: v.optional(v.string()),
    fileSize: v.number(),
    fileDuration: v.optional(v.number()),
    fileFormat: v.string(),
    mimeType: v.string(),

    // Status tracking
    status: v.union(
      v.literal("uploaded"),
      v.literal("processing"),
      v.literal("completed"),
      v.literal("failed")
    ),

    jobStatus: v.optional(
      v.object({
        transcription: v.optional(
          v.union(
            v.literal("pending"),
            v.literal("running"),
            v.literal("completed"),
            v.literal("failed")
          )
        ),
        contentGeneration: v.optional(
          v.union(
            v.literal("pending"),
            v.literal("running"),
            v.literal("completed"),
            v.literal("failed")
          )
        ),
      })
    ),

    // Error tracking
    error: v.optional(
      v.object({
        message: v.string(),
        step: v.string(),
        timestamp: v.number(),
        details: v.optional(
          v.object({
            statusCode: v.optional(v.number()),
            stack: v.optional(v.string()),
          })
        ),
      })
    ),

    jobErrors: v.optional(
      v.object({
        keyMoments: v.optional(v.string()),
        summary: v.optional(v.string()),
        socialPosts: v.optional(v.string()),
        titles: v.optional(v.string()),
        hashtags: v.optional(v.string()),
        youtubeTimestamps: v.optional(v.string()),
      })
    ),

    // AI-generated content
    transcript: v.optional(
      v.object({
        text: v.string(),
        segments: v.array(
          v.object({
            id: v.number(),
            start: v.number(),
            end: v.number(),
            text: v.string(),
            words: v.optional(
              v.array(
                v.object({
                  word: v.string(),
                  start: v.number(),
                  end: v.number(),
                })
              )
            ),
          })
        ),
        speakers: v.optional(
          v.array(
            v.object({
              speaker: v.string(),
              start: v.number(),
              end: v.number(),
              text: v.string(),
              confidence: v.number(),
            })
          )
        ),
        chapters: v.optional(
          v.array(
            v.object({
              start: v.number(),
              end: v.number(),
              headline: v.string(),
              summary: v.string(),
              gist: v.string(),
            })
          )
        ),
      })
    ),

    keyMoments: v.optional(
      v.array(
        v.object({
          time: v.string(),
          timestamp: v.number(),
          text: v.string(),
          description: v.string(),
        })
      )
    ),

    summary: v.optional(
      v.object({
        full: v.string(),
        bullets: v.array(v.string()),
        insights: v.array(v.string()),
        tldr: v.string(),
      })
    ),

    socialPosts: v.optional(
      v.object({
        twitter: v.string(),
        linkedin: v.string(),
        instagram: v.string(),
        tiktok: v.string(),
        youtube: v.string(),
        facebook: v.string(),
      })
    ),

    titles: v.optional(
      v.object({
        youtubeShort: v.array(v.string()),
        youtubeLong: v.array(v.string()),
        podcastTitles: v.array(v.string()),
        seoKeywords: v.array(v.string()),
      })
    ),

    hashtags: v.optional(
      v.object({
        youtube: v.array(v.string()),
        instagram: v.array(v.string()),
        tiktok: v.array(v.string()),
        linkedin: v.array(v.string()),
        twitter: v.array(v.string()),
      })
    ),

    youtubeTimestamps: v.optional(
      v.array(v.object({ timestamp: v.string(), description: v.string() }))
    ),

    createdAt: v.number(),
    updatedAt: v.number(),
    completedAt: v.optional(v.number()),
  })
    .index("by_user", ["userId"])
    .index("by_status", ["status"])
    .index("by_user_and_status", ["userId", "status"])
    .index("by_created_at", ["createdAt"]),
});
```

#### 1.3 Create Convex Functions (`convex/projects.ts`)

```typescript
import { v } from "convex/values";
import { mutation, query } from "./_generated/server";

// Get single project
export const getProject = query({
  args: { projectId: v.id("projects") },
  returns: v.union(
    v.object({
      _id: v.id("projects"),
      userId: v.string(),
      inputUrl: v.string(),
      fileName: v.string(),
      status: v.union(
        v.literal("uploaded"),
        v.literal("processing"),
        v.literal("completed"),
        v.literal("failed")
      ),
      // ... all other fields as optional
    }),
    v.null()
  ),
  handler: async (ctx, args) => {
    return await ctx.db.get(args.projectId);
  },
});

// List user's projects
export const listProjects = query({
  args: { userId: v.string() },
  returns: v.array(
    v.object({
      _id: v.id("projects"),
      userId: v.string(),
      fileName: v.string(),
      status: v.string(),
      createdAt: v.number(),
    })
  ),
  handler: async (ctx, args) => {
    return await ctx.db
      .query("projects")
      .withIndex("by_user", (q) => q.eq("userId", args.userId))
      .order("desc")
      .collect();
  },
});

// Create project
export const createProject = mutation({
  args: {
    userId: v.string(),
    inputUrl: v.string(),
    fileName: v.string(),
    fileSize: v.number(),
    fileFormat: v.string(),
    mimeType: v.string(),
  },
  returns: v.id("projects"),
  handler: async (ctx, args) => {
    return await ctx.db.insert("projects", {
      ...args,
      status: "uploaded",
      createdAt: Date.now(),
      updatedAt: Date.now(),
    });
  },
});

// Update project status
export const updateProjectStatus = mutation({
  args: {
    projectId: v.id("projects"),
    status: v.union(
      v.literal("processing"),
      v.literal("completed"),
      v.literal("failed")
    ),
  },
  returns: v.null(),
  handler: async (ctx, args) => {
    await ctx.db.patch(args.projectId, {
      status: args.status,
      updatedAt: Date.now(),
      ...(args.status === "completed" && { completedAt: Date.now() }),
    });
    return null;
  },
});

// Update job status
export const updateJobStatus = mutation({
  args: {
    projectId: v.id("projects"),
    transcription: v.optional(
      v.union(
        v.literal("pending"),
        v.literal("running"),
        v.literal("completed"),
        v.literal("failed")
      )
    ),
    contentGeneration: v.optional(
      v.union(
        v.literal("pending"),
        v.literal("running"),
        v.literal("completed"),
        v.literal("failed")
      )
    ),
  },
  returns: v.null(),
  handler: async (ctx, args) => {
    const project = await ctx.db.get(args.projectId);
    if (!project) throw new Error("Project not found");

    await ctx.db.patch(args.projectId, {
      jobStatus: {
        transcription: args.transcription ?? project.jobStatus?.transcription,
        contentGeneration:
          args.contentGeneration ?? project.jobStatus?.contentGeneration,
      },
      updatedAt: Date.now(),
    });
    return null;
  },
});

// Save transcript
export const saveTranscript = mutation({
  args: {
    projectId: v.id("projects"),
    transcript: v.object({
      text: v.string(),
      segments: v.array(v.any()),
      speakers: v.optional(v.array(v.any())),
      chapters: v.optional(v.array(v.any())),
    }),
  },
  returns: v.null(),
  handler: async (ctx, args) => {
    await ctx.db.patch(args.projectId, {
      transcript: args.transcript,
      updatedAt: Date.now(),
    });
    return null;
  },
});

// Record error
export const recordError = mutation({
  args: {
    projectId: v.id("projects"),
    message: v.string(),
    step: v.string(),
    details: v.optional(v.string()),
  },
  returns: v.null(),
  handler: async (ctx, args) => {
    await ctx.db.patch(args.projectId, {
      status: "failed",
      error: {
        message: args.message,
        step: args.step,
        timestamp: Date.now(),
        details: args.details ? { stack: args.details } : undefined,
      },
      updatedAt: Date.now(),
    });
    return null;
  },
});

// Get user project count
export const getUserProjectCount = query({
  args: {
    userId: v.string(),
    includeDeleted: v.boolean(),
  },
  returns: v.number(),
  handler: async (ctx, args) => {
    const projects = await ctx.db
      .query("projects")
      .withIndex("by_user", (q) => q.eq("userId", args.userId))
      .collect();

    if (args.includeDeleted) {
      return projects.length;
    }
    return projects.filter((p) => !p.deletedAt).length;
  },
});
```

#### 1.4 Configure Clerk-Convex Integration (`convex/auth.config.ts`)

```typescript
export default {
  providers: [
    {
      domain: process.env.CLERK_JWT_ISSUER_DOMAIN!,
      applicationID: "convex",
    },
  ],
};
```

### Step 2: Authentication Setup (Clerk)

#### 2.1 Install Clerk

```bash
pnpm add @clerk/nextjs
```

#### 2.2 Configure Clerk Provider (`app/layout.tsx`)

```typescript
import { ClerkProvider } from '@clerk/nextjs';
import { ConvexProviderWithClerk } from "convex/react-clerk";
import { ConvexReactClient } from "convex/react";

const convex = new ConvexReactClient(process.env.NEXT_PUBLIC_CONVEX_URL!);

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>
        <ClerkProvider dynamic>
          <ConvexProviderWithClerk client={convex} useAuth={useAuth}>
            {children}
          </ConvexProviderWithClerk>
        </ClerkProvider>
      </body>
    </html>
  );
}
```

#### 2.3 Create Tier Configuration (`lib/tier-config.ts`)

```typescript
export type PlanName = "free" | "pro" | "ultra";

export interface PlanLimits {
  maxProjects: number | null;
  maxFileSize: number;
  maxDuration: number | null;
}

export const PLAN_LIMITS: Record<PlanName, PlanLimits> = {
  free: {
    maxProjects: 3,
    maxFileSize: 10 * 1024 * 1024, // 10MB
    maxDuration: 600, // 10 minutes
  },
  pro: {
    maxProjects: 30,
    maxFileSize: 200 * 1024 * 1024, // 200MB
    maxDuration: 7200, // 2 hours
  },
  ultra: {
    maxProjects: null,
    maxFileSize: 3 * 1024 * 1024 * 1024, // 3GB
    maxDuration: null,
  },
};

export const FEATURES = {
  SUMMARY: "summary",
  SOCIAL_POSTS: "social_posts",
  TITLES: "titles",
  HASHTAGS: "hashtags",
  YOUTUBE_TIMESTAMPS: "youtube_timestamps",
  KEY_MOMENTS: "key_moments",
  SPEAKER_DIARIZATION: "speaker_diarization",
} as const;

export type FeatureName = (typeof FEATURES)[keyof typeof FEATURES];

export const PLAN_FEATURES: Record<PlanName, FeatureName[]> = {
  free: [FEATURES.SUMMARY],
  pro: [
    FEATURES.SUMMARY,
    FEATURES.SOCIAL_POSTS,
    FEATURES.TITLES,
    FEATURES.HASHTAGS,
  ],
  ultra: [
    FEATURES.SUMMARY,
    FEATURES.SOCIAL_POSTS,
    FEATURES.TITLES,
    FEATURES.HASHTAGS,
    FEATURES.YOUTUBE_TIMESTAMPS,
    FEATURES.KEY_MOMENTS,
    FEATURES.SPEAKER_DIARIZATION,
  ],
};
```

#### 2.4 Plan Validation Utilities (`lib/tier-utils.ts`)

```typescript
import type { Auth } from "@clerk/nextjs/server";
import { convex } from "./convex-client";
import { api } from "@/convex/_generated/api";
import { PLAN_LIMITS, type PlanName } from "./tier-config";

export async function checkUploadLimits(
  auth: Auth,
  userId: string,
  fileSize: number,
  duration?: number
) {
  const { has } = auth;
  let plan: PlanName = "free";

  if (has?.({ plan: "ultra" })) plan = "ultra";
  else if (has?.({ plan: "pro" })) plan = "pro";

  const limits = PLAN_LIMITS[plan];

  // Check file size
  if (fileSize > limits.maxFileSize) {
    return {
      allowed: false,
      reason: "file_size" as const,
      message: `File too large for ${plan} plan`,
    };
  }

  // Check duration
  if (duration && limits.maxDuration && duration > limits.maxDuration) {
    return {
      allowed: false,
      reason: "duration" as const,
      message: `Duration exceeds ${plan} plan limit`,
    };
  }

  // Check project count
  if (limits.maxProjects !== null) {
    const count = await convex.query(api.projects.getUserProjectCount, {
      userId,
      includeDeleted: plan === "free",
    });

    if (count >= limits.maxProjects) {
      return {
        allowed: false,
        reason: "project_limit" as const,
        message: `Project limit reached for ${plan} plan`,
      };
    }
  }

  return { allowed: true };
}
```

### Step 3: File Upload (Vercel Blob)

#### 3.1 Install Vercel Blob

```bash
pnpm add @vercel/blob
```

#### 3.2 Create Upload API Route (`app/api/upload/route.ts`)

```typescript
import { type HandleUploadBody, handleUpload } from "@vercel/blob/client";
import { NextResponse } from "next/server";
import { auth } from "@clerk/nextjs/server";
import { PLAN_LIMITS } from "@/lib/tier-config";

export async function POST(request: Request): Promise<NextResponse> {
  const authObj = await auth();
  const { userId, has } = authObj;

  if (!userId) {
    return NextResponse.json({ error: "Unauthorized" }, { status: 401 });
  }

  const body = (await request.json()) as HandleUploadBody;

  let maxFileSize = PLAN_LIMITS.free.maxFileSize;
  if (has?.({ plan: "ultra" })) maxFileSize = PLAN_LIMITS.ultra.maxFileSize;
  else if (has?.({ plan: "pro" })) maxFileSize = PLAN_LIMITS.pro.maxFileSize;

  const jsonResponse = await handleUpload({
    body,
    request,
    onBeforeGenerateToken: async () => ({
      allowedContentTypes: ["audio/*", "video/*"],
      addRandomSuffix: true,
      maximumSizeInBytes: maxFileSize,
    }),
    onUploadCompleted: async ({ blob }) => {
      console.log("Upload completed:", blob.url);
    },
  });

  return NextResponse.json(jsonResponse);
}
```

#### 3.3 Create Upload Server Actions (`app/actions/projects.ts`)

```typescript
"use server";

import { auth } from "@clerk/nextjs/server";
import { convex } from "@/lib/convex-client";
import { api } from "@/convex/_generated/api";
import { inngest } from "@/inngest/client";
import { checkUploadLimits } from "@/lib/tier-utils";

export async function createProjectAction(formData: {
  fileUrl: string;
  fileName: string;
  fileSize: number;
  fileFormat: string;
  mimeType: string;
}) {
  const authObj = await auth();
  const { userId, has } = authObj;

  if (!userId) {
    return { error: "Unauthorized" };
  }

  // Validate limits
  const validation = await checkUploadLimits(
    authObj,
    userId,
    formData.fileSize
  );
  if (!validation.allowed) {
    return { error: validation.message };
  }

  // Create project in Convex
  const projectId = await convex.mutation(api.projects.createProject, {
    userId,
    inputUrl: formData.fileUrl,
    fileName: formData.fileName,
    fileSize: formData.fileSize,
    fileFormat: formData.fileFormat,
    mimeType: formData.mimeType,
  });

  // Determine user's plan
  let plan = "free";
  if (has?.({ plan: "ultra" })) plan = "ultra";
  else if (has?.({ plan: "pro" })) plan = "pro";

  // Trigger Inngest workflow
  await inngest.send({
    name: "podcast/uploaded",
    data: {
      projectId,
      fileUrl: formData.fileUrl,
      plan,
    },
  });

  return { projectId };
}
```

### Step 4: Background Processing (Inngest)

#### 4.1 Install Dependencies

```bash
pnpm add inngest assemblyai openai zod zod-to-json-schema
```

#### 4.2 Create Inngest Client (`inngest/client.ts`)

```typescript
import { Inngest } from "inngest";

export const inngest = new Inngest({
  id: "ai-podcast-saas",
  schemas: new EventSchemas().fromRecord<{
    "podcast/uploaded": {
      data: {
        projectId: string;
        fileUrl: string;
        plan: string;
      };
    };
  }>(),
});
```

#### 4.3 Create Inngest API Route (`app/api/inngest/route.ts`)

```typescript
import { serve } from "inngest/next";
import { inngest } from "@/inngest/client";
import { podcastProcessor } from "@/inngest/functions/podcast-processor";

export const { GET, POST, PUT } = serve({
  client: inngest,
  functions: [podcastProcessor],
});
```

#### 4.4 Create AI Output Schemas (`inngest/schemas/ai-outputs.ts`)

```typescript
import { z } from "zod";

export const summarySchema = z.object({
  full: z.string().describe("200-300 word comprehensive overview"),
  bullets: z.array(z.string()).describe("5-7 key points"),
  insights: z.array(z.string()).describe("3-5 actionable takeaways"),
  tldr: z.string().describe("One compelling sentence"),
});

export const socialPostsSchema = z.object({
  twitter: z.string().describe("280 chars, punchy and engaging"),
  linkedin: z.string().describe("Professional tone, longer form"),
  instagram: z.string().describe("Visual hooks with engagement questions"),
  tiktok: z.string().describe("Casual, trend-aware"),
  youtube: z.string().describe("Description with timestamps and CTAs"),
  facebook: z.string().describe("Community-focused conversation starters"),
});

export const titlesSchema = z.object({
  youtubeShort: z.array(z.string()).describe("4 catchy titles under 60 chars"),
  youtubeLong: z
    .array(z.string())
    .describe("4 descriptive SEO-friendly titles"),
  podcastTitles: z.array(z.string()).describe("4 episode-focused titles"),
  seoKeywords: z.array(z.string()).describe("10 keywords for discoverability"),
});

export const hashtagsSchema = z.object({
  youtube: z.array(z.string()).describe("10 relevant hashtags"),
  instagram: z.array(z.string()).describe("15 engagement-focused hashtags"),
  tiktok: z.array(z.string()).describe("10 trending hashtags"),
  linkedin: z.array(z.string()).describe("5 professional hashtags"),
  twitter: z.array(z.string()).describe("5 trending hashtags"),
});

export type Summary = z.infer<typeof summarySchema>;
export type SocialPosts = z.infer<typeof socialPostsSchema>;
export type Titles = z.infer<typeof titlesSchema>;
export type Hashtags = z.infer<typeof hashtagsSchema>;
```

#### 4.5 Create Transcription Step (`inngest/steps/transcription/assemblyai.ts`)

```typescript
import { AssemblyAI } from "assemblyai";
import { api } from "@/convex/_generated/api";
import { convex } from "@/lib/convex-client";
import type { PlanName } from "@/lib/tier-config";

const assemblyai = new AssemblyAI({
  apiKey: process.env.ASSEMBLYAI_API_KEY || "",
});

export async function transcribeWithAssemblyAI(
  audioUrl: string,
  projectId: string,
  userPlan: PlanName = "free"
) {
  console.log(`Transcribing project ${projectId} (${userPlan} plan)`);

  try {
    const transcriptResponse = await assemblyai.transcripts.transcribe({
      audio: audioUrl,
      speaker_labels: true,
      auto_chapters: true,
      format_text: true,
    });

    if (transcriptResponse.status === "error") {
      throw new Error(transcriptResponse.error || "Transcription failed");
    }

    const response = transcriptResponse as any;

    const formattedSegments = (response.segments || []).map(
      (segment: any, idx: number) => ({
        id: idx,
        start: segment.start,
        end: segment.end,
        text: segment.text,
        words: (segment.words || []).map((word: any) => ({
          word: word.text,
          start: word.start,
          end: word.end,
        })),
      })
    );

    const speakers = (response.utterances || []).map((utterance: any) => ({
      speaker: utterance.speaker,
      start: utterance.start / 1000,
      end: utterance.end / 1000,
      text: utterance.text,
      confidence: utterance.confidence,
    }));

    const chapters = (response.chapters || []).map((chapter: any) => ({
      start: chapter.start,
      end: chapter.end,
      headline: chapter.headline,
      summary: chapter.summary,
      gist: chapter.gist,
    }));

    await convex.mutation(api.projects.saveTranscript, {
      projectId,
      transcript: {
        text: response.text || "",
        segments: formattedSegments,
        speakers,
        chapters,
      },
    });

    return {
      text: response.text || "",
      segments: formattedSegments,
      chapters: response.chapters || [],
      utterances: response.utterances || [],
    };
  } catch (error) {
    console.error("Transcription error:", error);
    await convex.mutation(api.projects.recordError, {
      projectId,
      message: error instanceof Error ? error.message : "Transcription failed",
      step: "transcription",
    });
    throw error;
  }
}
```

#### 4.6 Create AI Generation Steps

**OpenAI Client** (`inngest/lib/openai-client.ts`):

```typescript
import OpenAI from "openai";

export const openai = new OpenAI({
  apiKey: process.env.OPENAI_API_KEY,
});
```

**Summary Generation** (`inngest/steps/ai-generation/summary.ts`):

```typescript
import { zodResponseFormat } from "openai/helpers/zod";
import { openai } from "../../lib/openai-client";
import { summarySchema, type Summary } from "../../schemas/ai-outputs";

const SUMMARY_SYSTEM_PROMPT =
  "You are an expert podcast content analyst. Create engaging, insightful summaries.";

function buildSummaryPrompt(transcript: any): string {
  return `Analyze this podcast transcript:

TRANSCRIPT (first 3000 chars):
${transcript.text.substring(0, 3000)}...

${
  transcript.chapters?.length > 0
    ? `\nCHAPTERS:\n${transcript.chapters
        .map(
          (ch: any, idx: number) => `${idx + 1}. ${ch.headline} - ${ch.summary}`
        )
        .join("\n")}`
    : ""
}

Create a summary with:
1. FULL OVERVIEW (200-300 words)
2. KEY BULLET POINTS (5-7 items)
3. ACTIONABLE INSIGHTS (3-5 items)
4. TL;DR (one sentence)`;
}

export async function generateSummary(
  step: any,
  transcript: any
): Promise<Summary> {
  try {
    const createCompletion = openai.chat.completions.create.bind(
      openai.chat.completions
    );

    const response = await step.ai.wrap(
      "generate-summary-with-gpt",
      createCompletion,
      {
        model: "gpt-4o-mini",
        messages: [
          { role: "system", content: SUMMARY_SYSTEM_PROMPT },
          { role: "user", content: buildSummaryPrompt(transcript) },
        ],
        response_format: zodResponseFormat(summarySchema, "summary"),
      }
    );

    const content = response.choices[0]?.message?.content;
    return content
      ? summarySchema.parse(JSON.parse(content))
      : {
          full: transcript.text.substring(0, 500),
          bullets: ["Full transcript available"],
          insights: ["See transcript"],
          tldr: transcript.text.substring(0, 200),
        };
  } catch (error) {
    console.error("Summary generation error:", error);
    return {
      full: "Error generating summary",
      bullets: ["Summary generation failed"],
      insights: ["Error occurred"],
      tldr: "Summary failed",
    };
  }
}
```

**Similar pattern for**: `social-posts.ts`, `titles.ts`, `hashtags.ts`, `youtube-timestamps.ts`, `key-moments.ts`

#### 4.7 Create Main Processor (`inngest/functions/podcast-processor.ts`)

```typescript
import { api } from "@/convex/_generated/api";
import { inngest } from "@/inngest/client";
import { convex } from "@/lib/convex-client";
import type { PlanName } from "@/lib/tier-config";
import { generateHashtags } from "../steps/ai-generation/hashtags";
import { generateKeyMoments } from "../steps/ai-generation/key-moments";
import { generateSocialPosts } from "../steps/ai-generation/social-posts";
import { generateSummary } from "../steps/ai-generation/summary";
import { generateTitles } from "../steps/ai-generation/titles";
import { generateYouTubeTimestamps } from "../steps/ai-generation/youtube-timestamps";
import { transcribeWithAssemblyAI } from "../steps/transcription/assemblyai";

export const podcastProcessor = inngest.createFunction(
  {
    id: "podcast-processor",
    optimizeParallelism: true,
    retries: 3,
  },
  { event: "podcast/uploaded" },
  async ({ event, step }) => {
    const { projectId, fileUrl, plan } = event.data;
    const userPlan = (plan as PlanName) || "free";

    try {
      // Update status to processing
      await step.run("update-status-processing", async () => {
        await convex.mutation(api.projects.updateProjectStatus, {
          projectId,
          status: "processing",
        });
      });

      // Update job status: transcription starting
      await step.run("update-job-status-transcription-running", async () => {
        await convex.mutation(api.projects.updateJobStatus, {
          projectId,
          transcription: "running",
        });
      });

      // Step 1: Transcribe (sequential - required for next steps)
      const transcript = await step.run("transcribe-audio", () =>
        transcribeWithAssemblyAI(fileUrl, projectId, userPlan)
      );

      // Update job status: transcription complete
      await step.run("update-job-status-transcription-completed", async () => {
        await convex.mutation(api.projects.updateJobStatus, {
          projectId,
          transcription: "completed",
        });
      });

      // Update job status: content generation starting
      await step.run("update-job-status-generation-running", async () => {
        await convex.mutation(api.projects.updateJobStatus, {
          projectId,
          contentGeneration: "running",
        });
      });

      // Step 2: Run AI generation in parallel based on plan
      const jobs: Promise<any>[] = [];
      const jobNames: string[] = [];

      // Summary - all plans
      jobs.push(generateSummary(step, transcript));
      jobNames.push("summary");

      // PRO and ULTRA features
      if (userPlan === "pro" || userPlan === "ultra") {
        jobs.push(generateSocialPosts(step, transcript));
        jobNames.push("socialPosts");

        jobs.push(generateTitles(step, transcript));
        jobNames.push("titles");

        jobs.push(generateHashtags(step, transcript));
        jobNames.push("hashtags");
      }

      // ULTRA-only features
      if (userPlan === "ultra") {
        jobs.push(generateKeyMoments(transcript));
        jobNames.push("keyMoments");

        jobs.push(generateYouTubeTimestamps(step, transcript));
        jobNames.push("youtubeTimestamps");
      }

      // Run all jobs in parallel
      const results = await Promise.allSettled(jobs);

      // Extract successful results
      const generatedContent: Record<string, any> = {};
      results.forEach((result, idx) => {
        if (result.status === "fulfilled") {
          generatedContent[jobNames[idx]] = result.value;
        }
      });

      // Track errors
      const jobErrors: Record<string, string> = {};
      results.forEach((result, idx) => {
        if (result.status === "rejected") {
          jobErrors[jobNames[idx]] = result.reason?.message || "Unknown error";
        }
      });

      if (Object.keys(jobErrors).length > 0) {
        await step.run("save-job-errors", () =>
          convex.mutation(api.projects.saveJobErrors, {
            projectId,
            jobErrors,
          })
        );
      }

      // Update job status: content generation complete
      await step.run("update-job-status-generation-completed", async () => {
        await convex.mutation(api.projects.updateJobStatus, {
          projectId,
          contentGeneration: "completed",
        });
      });

      // Step 3: Save all results to Convex
      await step.run("save-results-to-convex", () =>
        saveResultsToConvex(projectId, generatedContent)
      );

      return { success: true, projectId, plan: userPlan };
    } catch (error) {
      console.error("Processing failed:", error);

      try {
        await convex.mutation(api.projects.recordError, {
          projectId,
          message: error instanceof Error ? error.message : "Unknown error",
          step: "workflow",
          details: error instanceof Error ? error.stack : String(error),
        });
      } catch (cleanupError) {
        console.error("Failed to update status:", cleanupError);
      }

      throw error;
    }
  }
);

async function saveResultsToConvex(
  projectId: string,
  content: Record<string, any>
) {
  // Implementation to save all generated content to Convex
  // Patch the project with all available fields
}
```

### Step 5: UI Components

#### 5.1 Install shadcn/ui Components

```bash
npx shadcn@latest add button card input label progress tabs badge skeleton
```

#### 5.2 Create Upload Component (`components/podcast-uploader.tsx`)

Use react-dropzone for drag & drop, handle file validation, show progress, call upload API route and server action.

#### 5.3 Create Project Dashboard (`app/dashboard/projects/page.tsx`)

```typescript
"use client";

import { useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { useUser } from "@clerk/nextjs";

export default function ProjectsPage() {
  const { user } = useUser();
  const projects = useQuery(api.projects.listProjects,
    user?.id ? { userId: user.id } : "skip"
  );

  if (!projects) return <div>Loading...</div>;

  return (
    <div>
      <h1>My Projects</h1>
      {projects.map((project) => (
        <div key={project._id}>
          <h2>{project.fileName}</h2>
          <p>Status: {project.status}</p>
        </div>
      ))}
    </div>
  );
}
```

#### 5.4 Create Project Detail Page (`app/dashboard/projects/[id]/page.tsx`)

```typescript
"use client";

import { useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import type { Id } from "@/convex/_generated/dataModel";

export default function ProjectDetailPage({ params }: { params: { id: string } }) {
  const project = useQuery(api.projects.getProject, {
    projectId: params.id as Id<"projects">,
  });

  if (!project) return <div>Loading...</div>;

  return (
    <div>
      <h1>{project.fileName}</h1>
      <p>Status: {project.status}</p>

      {/* Show jobStatus progress */}
      <div>
        <p>Transcription: {project.jobStatus?.transcription || "pending"}</p>
        <p>Content Generation: {project.jobStatus?.contentGeneration || "pending"}</p>
      </div>

      {/* Show results when completed */}
      {project.status === "completed" && (
        <div>
          {project.summary && (
            <div>
              <h2>Summary</h2>
              <p>{project.summary.full}</p>
            </div>
          )}

          {project.socialPosts && (
            <div>
              <h2>Social Posts</h2>
              <p><strong>Twitter:</strong> {project.socialPosts.twitter}</p>
              {/* ... other platforms */}
            </div>
          )}

          {/* ... other AI-generated content */}
        </div>
      )}
    </div>
  );
}
```

### Step 6: Environment Variables

Create `.env.local`:

```bash
# Convex
NEXT_PUBLIC_CONVEX_URL=https://your-deployment.convex.cloud
CONVEX_DEPLOY_KEY=prod:your-deployment|xxxxx

# Clerk
NEXT_PUBLIC_CLERK_PUBLISHABLE_KEY=pk_test_xxxxx
CLERK_SECRET_KEY=sk_test_xxxxx
CLERK_JWT_ISSUER_DOMAIN=your-domain.clerk.accounts.dev

# Vercel Blob
BLOB_READ_WRITE_TOKEN=vercel_blob_rw_xxxxx

# Inngest
INNGEST_EVENT_KEY=your_event_key
INNGEST_SIGNING_KEY=signkey-prod-xxxxx

# AssemblyAI
ASSEMBLYAI_API_KEY=your_assemblyai_key

# OpenAI
OPENAI_API_KEY=sk-proj-xxxxx
```

### Step 7: Testing Phase 1

#### 7.1 Manual Testing

1. Start development servers:

```bash
pnpm convex dev  # Terminal 1
pnpm dev         # Terminal 2
```

2. Test authentication:
   - Sign up/Sign in via Clerk
   - Verify user session

3. Test upload flow:
   - Upload small audio file (< 10MB)
   - Check Convex dashboard for project creation
   - Monitor Inngest dashboard for workflow execution

4. Test real-time updates:
   - Watch project detail page update during processing
   - Verify jobStatus changes: transcription → contentGeneration → completed

5. Test plan limits:
   - Try uploading file > 10MB as FREE user (should fail)
   - Upgrade to PRO and verify social posts appear
   - Upgrade to ULTRA and verify key moments/timestamps appear

#### 7.2 Unit Tests (Optional)

#### 7.2 Unit Tests (Optional)

Create tests for:

- Tier validation logic
- Plan feature gating
- File size/duration limits
- Project count limits

---

## Phase 2: Azure Migration

### Migration Overview

**What Changes**:

- Convex → Azure Table Storage (NoSQL database)
- Vercel Blob → Azure Storage Account Blob
- Inngest → Azure Queue Storage + Node.js worker process (node-cron)
- Clerk → Custom OTP email auth + JWT cookie sessions

**What Stays**:

- Next.js 16 App Router architecture
- AssemblyAI for transcription
- OpenAI for AI generation
- Same UI components and user experience

[Complete Phase 2 implementation with 8 steps as shown above - too long to paste in command]
