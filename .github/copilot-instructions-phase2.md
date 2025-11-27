# Phase 2: Azure Migration - Complete Implementation Guide

> This document contains the complete Phase 2 implementation. Append this content to `.github/copilot-instructions.md` after the Phase 1 section.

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

### Step 1: Database Migration (Azure Table Storage)

#### 1.1 Install Azure SDK

```bash
pnpm add @azure/data-tables @azure/identity
```

#### 1.2 Create Table Storage Client (`lib/azure-table-client.ts`)

```typescript
import { TableClient, AzureNamedKeyCredential } from "@azure/data-tables";

const account = process.env.AZURE_STORAGE_ACCOUNT_NAME!;
const accountKey = process.env.AZURE_STORAGE_ACCOUNT_KEY!;
const tableName = "projects";

const credential = new AzureNamedKeyCredential(account, accountKey);
export const tableClient = new TableClient(
  `https://${account}.table.core.windows.net`,
  tableName,
  credential
);
```

#### 1.3 Create Project Repository (`lib/repositories/project-repository.ts`)

```typescript
import { tableClient } from "../azure-table-client";
import type { TableEntity } from "@azure/data-tables";

export interface Project {
  partitionKey: string; // userId
  rowKey: string; // projectId (GUID)
  userId: string;
  inputUrl: string;
  fileName: string;
  fileSize: number;
  fileFormat: string;
  mimeType: string;
  status: "uploaded" | "processing" | "completed" | "failed";

  // Job status (stored as JSON string)
  jobStatus?: string;

  // AI-generated content (stored as JSON strings)
  transcript?: string;
  keyMoments?: string;
  summary?: string;
  socialPosts?: string;
  titles?: string;
  hashtags?: string;
  youtubeTimestamps?: string;

  // Error tracking
  error?: string;
  jobErrors?: string;

  // Timestamps
  createdAt: number;
  updatedAt: number;
  completedAt?: number;
  deletedAt?: number;
}

export class ProjectRepository {
  async create(
    project: Omit<Project, "rowKey" | "partitionKey">
  ): Promise<string> {
    const projectId = crypto.randomUUID();
    const entity: TableEntity<Project> = {
      partitionKey: project.userId,
      rowKey: projectId,
      ...project,
    };

    await tableClient.createEntity(entity);
    return projectId;
  }

  async getById(userId: string, projectId: string): Promise<Project | null> {
    try {
      const entity = await tableClient.getEntity<Project>(userId, projectId);
      return this.parseProject(entity);
    } catch (error: any) {
      if (error.statusCode === 404) return null;
      throw error;
    }
  }

  async listByUser(userId: string): Promise<Project[]> {
    const entities = tableClient.listEntities<Project>({
      queryOptions: { filter: `PartitionKey eq '${userId}'` },
    });

    const projects: Project[] = [];
    for await (const entity of entities) {
      projects.push(this.parseProject(entity));
    }

    return projects.sort((a, b) => b.createdAt - a.createdAt);
  }

  async update(
    userId: string,
    projectId: string,
    updates: Partial<Project>
  ): Promise<void> {
    const existing = await this.getById(userId, projectId);
    if (!existing) throw new Error("Project not found");

    await tableClient.updateEntity(
      {
        partitionKey: userId,
        rowKey: projectId,
        ...updates,
        updatedAt: Date.now(),
      },
      "Merge"
    );
  }

  async updateStatus(
    userId: string,
    projectId: string,
    status: "processing" | "completed" | "failed"
  ): Promise<void> {
    const updates: Partial<Project> = { status, updatedAt: Date.now() };
    if (status === "completed") {
      updates.completedAt = Date.now();
    }
    await this.update(userId, projectId, updates);
  }

  async saveTranscript(
    userId: string,
    projectId: string,
    transcript: any
  ): Promise<void> {
    await this.update(userId, projectId, {
      transcript: JSON.stringify(transcript),
    });
  }

  async saveGeneratedContent(
    userId: string,
    projectId: string,
    content: Record<string, any>
  ): Promise<void> {
    const updates: Partial<Project> = {};

    if (content.summary) updates.summary = JSON.stringify(content.summary);
    if (content.socialPosts)
      updates.socialPosts = JSON.stringify(content.socialPosts);
    if (content.titles) updates.titles = JSON.stringify(content.titles);
    if (content.hashtags) updates.hashtags = JSON.stringify(content.hashtags);
    if (content.keyMoments)
      updates.keyMoments = JSON.stringify(content.keyMoments);
    if (content.youtubeTimestamps) {
      updates.youtubeTimestamps = JSON.stringify(content.youtubeTimestamps);
    }

    await this.update(userId, projectId, updates);
  }

  async recordError(
    userId: string,
    projectId: string,
    error: { message: string; step: string; details?: string }
  ): Promise<void> {
    await this.update(userId, projectId, {
      status: "failed",
      error: JSON.stringify({
        message: error.message,
        step: error.step,
        timestamp: Date.now(),
        details: error.details,
      }),
    });
  }

  async getUserProjectCount(
    userId: string,
    includeDeleted: boolean
  ): Promise<number> {
    const projects = await this.listByUser(userId);
    if (includeDeleted) return projects.length;
    return projects.filter((p) => !p.deletedAt).length;
  }

  private parseProject(entity: TableEntity<Project>): Project {
    const project = { ...entity } as Project;

    // Parse JSON strings back to objects
    if (project.transcript) {
      try {
        project.transcript = JSON.parse(project.transcript as any);
      } catch (e) {}
    }
    if (project.summary) {
      try {
        project.summary = JSON.parse(project.summary as any);
      } catch (e) {}
    }

    return project;
  }
}

export const projectRepository = new ProjectRepository();
```

#### 1.4 Update API Routes to Use Repository

```typescript
// Example: app/api/projects/[id]/route.ts
import { projectRepository } from "@/lib/repositories/project-repository";
import { auth } from "@/lib/auth";

export async function GET(
  request: Request,
  { params }: { params: { id: string } }
) {
  const session = await auth.getSession(request);
  if (!session) {
    return Response.json({ error: "Unauthorized" }, { status: 401 });
  }

  const project = await projectRepository.getById(session.userId, params.id);
  if (!project) {
    return Response.json({ error: "Not found" }, { status: 404 });
  }

  return Response.json(project);
}
```

### Step 2: File Storage Migration (Azure Storage Blob)

#### 2.1 Install Azure Blob SDK

```bash
pnpm add @azure/storage-blob
```

#### 2.2 Create Blob Storage Client (`lib/azure-blob-client.ts`)

```typescript
import {
  BlobServiceClient,
  StorageSharedKeyCredential,
  generateBlobSASQueryParameters,
  BlobSASPermissions,
} from "@azure/storage-blob";

const account = process.env.AZURE_STORAGE_ACCOUNT_NAME!;
const accountKey = process.env.AZURE_STORAGE_ACCOUNT_KEY!;
const containerName = "podcast-uploads";

const sharedKeyCredential = new StorageSharedKeyCredential(account, accountKey);
const blobServiceClient = new BlobServiceClient(
  `https://${account}.blob.core.windows.net`,
  sharedKeyCredential
);

export const containerClient =
  blobServiceClient.getContainerClient(containerName);

export async function generateUploadSasUrl(
  blobName: string,
  maxFileSizeBytes: number
): Promise<string> {
  const blobClient = containerClient.getBlobClient(blobName);

  const sasOptions = {
    containerName,
    blobName,
    permissions: BlobSASPermissions.parse("w"),
    startsOn: new Date(),
    expiresOn: new Date(Date.now() + 60 * 60 * 1000), // 1 hour
  };

  const sasToken = generateBlobSASQueryParameters(
    sasOptions,
    sharedKeyCredential
  ).toString();
  return `${blobClient.url}?${sasToken}`;
}

export function getBlobUrl(blobName: string): string {
  const blobClient = containerClient.getBlobClient(blobName);
  return blobClient.url;
}
```

#### 2.3 Update Upload API Route (`app/api/upload/route.ts`)

```typescript
import { NextResponse } from "next/server";
import { auth } from "@/lib/auth";
import { generateUploadSasUrl } from "@/lib/azure-blob-client";
import { PLAN_LIMITS } from "@/lib/tier-config";

export async function POST(request: Request): Promise<NextResponse> {
  const session = await auth.getSession(request);
  if (!session) {
    return NextResponse.json({ error: "Unauthorized" }, { status: 401 });
  }

  const { fileName, fileSize } = await request.json();

  const userPlan = session.plan || "free";
  const maxFileSize = PLAN_LIMITS[userPlan].maxFileSize;

  if (fileSize > maxFileSize) {
    return NextResponse.json(
      { error: "File too large for your plan" },
      { status: 400 }
    );
  }

  const blobName = `${session.userId}/${crypto.randomUUID()}-${fileName}`;
  const uploadUrl = await generateUploadSasUrl(blobName, maxFileSize);

  return NextResponse.json({ uploadUrl, blobName });
}
```

### Step 3: Custom Authentication (OTP Email + JWT)

#### 3.1 Install Dependencies

```bash
pnpm add jsonwebtoken bcrypt nodemailer
pnpm add -D @types/jsonwebtoken @types/bcrypt @types/nodemailer
```

#### 3.2 Create Auth Utilities (`lib/auth.ts`)

```typescript
import jwt from "jsonwebtoken";
import { cookies } from "next/headers";

const JWT_SECRET = process.env.JWT_SECRET!;
const JWT_COOKIE_NAME = "auth_token";

export interface Session {
  userId: string;
  email: string;
  plan: "free" | "pro" | "ultra";
}

export class Auth {
  static createToken(session: Session): string {
    return jwt.sign(session, JWT_SECRET, { expiresIn: "7d" });
  }

  static verifyToken(token: string): Session | null {
    try {
      return jwt.verify(token, JWT_SECRET) as Session;
    } catch (error) {
      return null;
    }
  }

  static async getSession(request: Request): Promise<Session | null> {
    const cookieStore = await cookies();
    const token = cookieStore.get(JWT_COOKIE_NAME)?.value;
    if (!token) return null;
    return this.verifyToken(token);
  }

  static async setSessionCookie(session: Session): Promise<void> {
    const token = this.createToken(session);
    const cookieStore = await cookies();

    cookieStore.set(JWT_COOKIE_NAME, token, {
      httpOnly: true,
      secure: process.env.NODE_ENV === "production",
      sameSite: "lax",
      maxAge: 7 * 24 * 60 * 60,
      path: "/",
    });
  }

  static async clearSessionCookie(): Promise<void> {
    const cookieStore = await cookies();
    cookieStore.delete(JWT_COOKIE_NAME);
  }
}

export const auth = Auth;
```

#### 3.3 Create OTP Service (`lib/otp-service.ts`)

```typescript
import crypto from "crypto";
import nodemailer from "nodemailer";
import { tableClient } from "./azure-table-client";

const transporter = nodemailer.createTransport({
  host: process.env.SMTP_HOST,
  port: Number(process.env.SMTP_PORT),
  auth: {
    user: process.env.SMTP_USER,
    pass: process.env.SMTP_PASS,
  },
});

export class OTPService {
  static async sendOTP(email: string): Promise<void> {
    const code = crypto.randomInt(100000, 999999).toString();
    const expiresAt = Date.now() + 10 * 60 * 1000;

    await tableClient.upsertEntity({
      partitionKey: "otp",
      rowKey: email,
      code,
      expiresAt,
      createdAt: Date.now(),
    });

    await transporter.sendMail({
      from: process.env.SMTP_FROM,
      to: email,
      subject: "Your Login Code",
      html: `<h2>Your login code is: ${code}</h2><p>Expires in 10 minutes.</p>`,
    });
  }

  static async verifyOTP(email: string, code: string): Promise<boolean> {
    try {
      const entity = await tableClient.getEntity("otp", email);
      if (!entity || entity.code !== code || entity.expiresAt < Date.now()) {
        return false;
      }
      await tableClient.deleteEntity("otp", email);
      return true;
    } catch (error) {
      return false;
    }
  }
}
```

#### 3.4 Create Auth API Routes

**Send OTP** (`app/api/auth/send-otp/route.ts`):

```typescript
import { NextResponse } from "next/server";
import { OTPService } from "@/lib/otp-service";

export async function POST(request: Request) {
  const { email } = await request.json();
  if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
    return NextResponse.json({ error: "Invalid email" }, { status: 400 });
  }
  await OTPService.sendOTP(email);
  return NextResponse.json({ success: true });
}
```

**Verify OTP** (`app/api/auth/verify-otp/route.ts`):

```typescript
import { NextResponse } from "next/server";
import { OTPService } from "@/lib/otp-service";
import { auth } from "@/lib/auth";
import { tableClient } from "@/lib/azure-table-client";

export async function POST(request: Request) {
  const { email, code } = await request.json();
  const isValid = await OTPService.verifyOTP(email, code);

  if (!isValid) {
    return NextResponse.json(
      { error: "Invalid or expired code" },
      { status: 400 }
    );
  }

  let user;
  try {
    user = await tableClient.getEntity("users", email);
  } catch (error) {
    const userId = crypto.randomUUID();
    user = {
      partitionKey: "users",
      rowKey: email,
      userId,
      email,
      plan: "free",
      createdAt: Date.now(),
    };
    await tableClient.createEntity(user);
  }

  await auth.setSessionCookie({
    userId: user.userId,
    email: user.email,
    plan: user.plan,
  });

  return NextResponse.json({ success: true });
}
```

**Logout** (`app/api/auth/logout/route.ts`):

```typescript
import { NextResponse } from "next/server";
import { auth } from "@/lib/auth";

export async function POST(request: Request) {
  await auth.clearSessionCookie();
  return NextResponse.json({ success: true });
}
```

### Step 4: Job Queue (Azure Queue Storage + Node.js Worker)

#### 4.1 Install Azure Queue SDK

```bash
pnpm add @azure/storage-queue node-cron
```

#### 4.2 Create Queue Client (`lib/azure-queue-client.ts`)

```typescript
import {
  QueueServiceClient,
  StorageSharedKeyCredential,
} from "@azure/storage-queue";

const account = process.env.AZURE_STORAGE_ACCOUNT_NAME!;
const accountKey = process.env.AZURE_STORAGE_ACCOUNT_KEY!;
const queueName = "podcast-processing";

const sharedKeyCredential = new StorageSharedKeyCredential(account, accountKey);
const queueServiceClient = new QueueServiceClient(
  `https://${account}.queue.core.windows.net`,
  sharedKeyCredential
);

export const queueClient = queueServiceClient.getQueueClient(queueName);
await queueClient.createIfNotExists();

export async function enqueueJob(message: {
  projectId: string;
  fileUrl: string;
  plan: string;
  userId: string;
}) {
  const messageText = JSON.stringify(message);
  await queueClient.sendMessage(Buffer.from(messageText).toString("base64"));
}

export async function dequeueJob() {
  const response = await queueClient.receiveMessages({ numberOfMessages: 1 });
  if (response.receivedMessageItems.length === 0) return null;

  const message = response.receivedMessageItems[0];
  const messageText = Buffer.from(message.messageText, "base64").toString(
    "utf-8"
  );
  const job = JSON.parse(messageText);

  return {
    job,
    messageId: message.messageId,
    popReceipt: message.popReceipt,
  };
}

export async function deleteJob(messageId: string, popReceipt: string) {
  await queueClient.deleteMessage(messageId, popReceipt);
}
```

#### 4.3 Create Background Worker (`worker/index.ts`)

```typescript
import cron from "node-cron";
import { dequeueJob, deleteJob } from "../lib/azure-queue-client";
import { processProject } from "./processor";

console.log("Starting podcast processing worker...");

cron.schedule("*/30 * * * * *", async () => {
  console.log("Checking for new jobs...");
  const job = await dequeueJob();

  if (!job) {
    console.log("No jobs in queue");
    return;
  }

  console.log("Processing job:", job.job.projectId);

  try {
    await processProject(job.job);
    await deleteJob(job.messageId, job.popReceipt);
    console.log("Job completed:", job.job.projectId);
  } catch (error) {
    console.error("Job failed:", error);
  }
});

console.log("Worker started. Polling every 30 seconds...");
```

#### 4.4 Create Processor (`worker/processor.ts`)

```typescript
import { projectRepository } from "../lib/repositories/project-repository";
import { transcribeWithAssemblyAI } from "./steps/transcription";
import { generateSummary } from "./steps/ai-generation/summary";
import { generateSocialPosts } from "./steps/ai-generation/social-posts";
import { generateTitles } from "./steps/ai-generation/titles";
import { generateHashtags } from "./steps/ai-generation/hashtags";
import { generateYouTubeTimestamps } from "./steps/ai-generation/youtube-timestamps";
import { generateKeyMoments } from "./steps/ai-generation/key-moments";

export async function processProject(job: {
  projectId: string;
  fileUrl: string;
  plan: string;
  userId: string;
}) {
  const { projectId, fileUrl, plan, userId } = job;

  try {
    await projectRepository.updateStatus(userId, projectId, "processing");
    await projectRepository.update(userId, projectId, {
      jobStatus: JSON.stringify({
        transcription: "running",
        contentGeneration: "pending",
      }),
    });

    const transcript = await transcribeWithAssemblyAI(
      fileUrl,
      userId,
      projectId,
      plan
    );

    await projectRepository.update(userId, projectId, {
      jobStatus: JSON.stringify({
        transcription: "completed",
        contentGeneration: "running",
      }),
    });

    const jobs: Promise<any>[] = [];
    const jobNames: string[] = [];

    jobs.push(generateSummary(transcript));
    jobNames.push("summary");

    if (plan === "pro" || plan === "ultra") {
      jobs.push(generateSocialPosts(transcript));
      jobNames.push("socialPosts");

      jobs.push(generateTitles(transcript));
      jobNames.push("titles");

      jobs.push(generateHashtags(transcript));
      jobNames.push("hashtags");
    }

    if (plan === "ultra") {
      jobs.push(generateKeyMoments(transcript));
      jobNames.push("keyMoments");

      jobs.push(generateYouTubeTimestamps(transcript));
      jobNames.push("youtubeTimestamps");
    }

    const results = await Promise.allSettled(jobs);
    const generatedContent: Record<string, any> = {};
    const jobErrors: Record<string, string> = {};

    results.forEach((result, idx) => {
      if (result.status === "fulfilled") {
        generatedContent[jobNames[idx]] = result.value;
      } else {
        jobErrors[jobNames[idx]] = result.reason?.message || "Unknown error";
      }
    });

    if (Object.keys(jobErrors).length > 0) {
      await projectRepository.update(userId, projectId, {
        jobErrors: JSON.stringify(jobErrors),
      });
    }

    await projectRepository.update(userId, projectId, {
      jobStatus: JSON.stringify({
        transcription: "completed",
        contentGeneration: "completed",
      }),
    });

    await projectRepository.saveGeneratedContent(
      userId,
      projectId,
      generatedContent
    );
    await projectRepository.updateStatus(userId, projectId, "completed");

    console.log("Project processing complete:", projectId);
  } catch (error) {
    console.error("Project processing error:", error);
    await projectRepository.recordError(userId, projectId, {
      message: error instanceof Error ? error.message : "Unknown error",
      step: "workflow",
      details: error instanceof Error ? error.stack : String(error),
    });
    throw error;
  }
}
```

#### 4.5 Worker Package (`worker/package.json`)

```json
{
  "name": "podcast-worker",
  "version": "1.0.0",
  "type": "module",
  "scripts": {
    "start": "node --loader ts-node/esm index.ts",
    "dev": "nodemon --exec node --loader ts-node/esm index.ts"
  },
  "dependencies": {
    "@azure/data-tables": "^13.2.2",
    "@azure/storage-queue": "^12.15.0",
    "assemblyai": "^4.19.0",
    "node-cron": "^3.0.2",
    "openai": "^6.9.0",
    "zod": "^4.1.12"
  },
  "devDependencies": {
    "@types/node": "^20",
    "@types/node-cron": "^3.0.8",
    "nodemon": "^3.0.1",
    "ts-node": "^10.9.1",
    "typescript": "^5"
  }
}
```

### Step 5: UI Migration (Polling Instead of Real-time)

Replace Convex's `useQuery` with polling:

```typescript
"use client";

import { useEffect, useState } from "react";

export default function ProjectDetailPage({ params }: { params: { id: string } }) {
  const [project, setProject] = useState(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    const fetchProject = async () => {
      const res = await fetch(`/api/projects/${params.id}`);
      const data = await res.json();
      setProject(data);
      setLoading(false);
    };

    fetchProject();

    const interval = setInterval(() => {
      if (project?.status === "processing") {
        fetchProject();
      }
    }, 5000);

    return () => clearInterval(interval);
  }, [params.id, project?.status]);

  if (loading) return <div>Loading...</div>;
  if (!project) return <div>Project not found</div>;

  return (
    <div>
      <h1>{project.fileName}</h1>
      <p>Status: {project.status}</p>

      {project.status === "processing" && project.jobStatus && (
        <div>
          <p>Transcription: {JSON.parse(project.jobStatus).transcription}</p>
          <p>Content Generation: {JSON.parse(project.jobStatus).contentGeneration}</p>
        </div>
      )}

      {project.status === "completed" && project.summary && (
        <div>
          <h2>Summary</h2>
          <p>{JSON.parse(project.summary).full}</p>
        </div>
      )}
    </div>
  );
}
```

### Step 6: Environment Variables (Azure)

Update `.env.local`:

```bash
# Azure Storage Account
AZURE_STORAGE_ACCOUNT_NAME=your_storage_account
AZURE_STORAGE_ACCOUNT_KEY=your_account_key

# JWT Secret
JWT_SECRET=your_random_secret_key_here

# SMTP (for OTP emails)
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=your_email@gmail.com
SMTP_PASS=your_app_password
SMTP_FROM=noreply@yourapp.com

# AssemblyAI (same as Phase 1)
ASSEMBLYAI_API_KEY=your_assemblyai_key

# OpenAI (same as Phase 1)
OPENAI_API_KEY=sk-proj-xxxxx
```

### Step 7: Deployment (Azure)

#### 7.1 Deploy Next.js App

**Option A: Azure Static Web Apps**:

```bash
npx @azure/static-web-apps-cli init
npx @azure/static-web-apps-cli deploy
```

**Option B: Azure App Service**:

```bash
az webapp up --name your-app-name --resource-group your-rg --runtime "NODE:18-lts"
```

#### 7.2 Deploy Worker Process

**Dockerfile** (worker):

```dockerfile
FROM node:18-alpine
WORKDIR /app
COPY worker/package*.json ./
RUN npm install
COPY worker/ ./
CMD ["npm", "start"]
```

**Deploy to Azure Container Apps**:

```bash
az containerapp create \
  --name podcast-worker \
  --resource-group your-rg \
  --environment your-env \
  --image your-registry.azurecr.io/podcast-worker:latest \
  --min-replicas 1 \
  --max-replicas 3
```

#### 7.3 Configure Azure Resources

```bash
# Create Storage Account
az storage account create \
  --name yourstorageaccount \
  --resource-group your-rg \
  --location eastus \
  --sku Standard_LRS

# Create Table
az storage table create \
  --name projects \
  --account-name yourstorageaccount

# Create Blob Container
az storage container create \
  --name podcast-uploads \
  --account-name yourstorageaccount \
  --public-access off

# Create Queue
az storage queue create \
  --name podcast-processing \
  --account-name yourstorageaccount
```

### Step 8: Testing Phase 2

#### 8.1 Manual Testing

1. **Test custom auth**:
   - Request OTP via email
   - Verify OTP and receive JWT cookie
   - Verify session persists across requests

2. **Test file upload to Azure Blob**:
   - Request SAS URL
   - Upload file from client
   - Verify blob appears in Azure Storage

3. **Test job queue**:
   - Create project and enqueue job
   - Monitor worker logs
   - Verify project status updates

4. **Test polling UI**:
   - Upload file and navigate to project detail
   - Verify page polls for updates every 5 seconds
   - Confirm UI updates when status changes

5. **Test plan limits** (same as Phase 1)

#### 8.2 Integration Tests

Create tests for:

- Azure Table Storage CRUD operations
- Azure Blob upload/download
- Azure Queue enqueue/dequeue
- OTP generation and verification
- JWT token creation and verification
- Worker job processing

---

## Testing Strategy

### Unit Tests

**Phase 1**:

```typescript
// __tests__/tier-utils.test.ts
import { checkUploadLimits } from "@/lib/tier-utils";

describe("checkUploadLimits", () => {
  it("should reject files larger than plan limit", async () => {
    const mockAuth = { has: jest.fn(() => false) };
    const result = await checkUploadLimits(
      mockAuth as any,
      "user123",
      20 * 1024 * 1024
    );
    expect(result.allowed).toBe(false);
    expect(result.reason).toBe("file_size");
  });
});
```

**Phase 2**:

```typescript
// __tests__/project-repository.test.ts
import { ProjectRepository } from "@/lib/repositories/project-repository";

describe("ProjectRepository", () => {
  const repo = new ProjectRepository();

  it("should create and retrieve project", async () => {
    const projectId = await repo.create({
      userId: "user123",
      inputUrl: "https://example.com/file.mp3",
      fileName: "test.mp3",
      fileSize: 1024,
      fileFormat: "mp3",
      mimeType: "audio/mpeg",
      status: "uploaded",
      createdAt: Date.now(),
      updatedAt: Date.now(),
    });

    const project = await repo.getById("user123", projectId);
    expect(project).toBeDefined();
    expect(project?.fileName).toBe("test.mp3");
  });
});
```

### End-to-End Tests

```typescript
// e2e/upload-flow.spec.ts
import { test, expect } from "@playwright/test";

test("complete upload and processing flow", async ({ page }) => {
  await page.goto("/");
  await page.click("text=Sign In");
  await page.fill('input[type="email"]', "test@example.com");

  await page.goto("/upload");
  await page.setInputFiles('input[type="file"]', "test-audio.mp3");
  await page.click("text=Upload");

  await page.waitForURL("/projects/*");
  await expect(page.locator("text=Processing")).toBeVisible();
  await expect(page.locator("text=Completed")).toBeVisible({ timeout: 120000 });
  await expect(page.locator("text=Summary")).toBeVisible();
});
```

---

## Migration Checklist

### Pre-Migration (Phase 1 → Phase 2)

- [ ] Back up all Convex data
- [ ] Export user data from Clerk
- [ ] Document current API endpoints
- [ ] Test Phase 1 thoroughly

### Migration Steps

- [ ] Create Azure Storage Account
- [ ] Create Azure Table Storage tables
- [ ] Create Azure Blob containers
- [ ] Create Azure Queue
- [ ] Set up SMTP for OTP emails
- [ ] Implement custom auth (OTP + JWT)
- [ ] Migrate database layer (Convex → Azure Tables)
- [ ] Migrate file storage (Vercel Blob → Azure Blob)
- [ ] Implement job queue (Inngest → Azure Queue)
- [ ] Create worker process with node-cron
- [ ] Update UI for polling (remove Convex subscriptions)
- [ ] Test all features in Azure environment
- [ ] Migrate users gradually (dual-run period)
- [ ] Monitor Azure costs and performance
- [ ] Decommission Phase 1 services

### Post-Migration

- [ ] Verify all features work in production
- [ ] Monitor worker process stability
- [ ] Set up Azure monitoring/alerts
- [ ] Optimize Azure resource costs
- [ ] Update documentation
- [ ] Train team on Azure operations
