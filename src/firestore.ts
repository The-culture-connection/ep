import * as admin from 'firebase-admin';
import { v4 as uuidv4 } from 'uuid';

export interface DocumentRecord {
  docId: string;
  dataset: number;
  filename: string;
  filenameStem: string;
  sourceType: 'zip' | 'html';
  dojUrl: string;
  storagePath: string;
  ingestedAt: string;
  status: 'uploaded' | 'skipped' | 'error';
  errorMessage?: string;
  contentType: string;
  sizeBytes: number;
  sha256?: string;
  etag?: string;
}

export interface IngestionRun {
  runId: string;
  startedAt: string;
  endedAt?: string;
  datasets: number[];
  totalsUploaded: number;
  totalsSkipped: number;
  totalsErrors: number;
  errors: Array<{ dataset: number; error: string }>;
}

export interface DatasetCrawlState {
  datasetNumber: number;
  lastCompletedPage: number;
  seenUrlCount: number;
  updatedAt: string;
}

export class FirestoreService {
  private db: admin.firestore.Firestore;

  constructor() {
    if (!admin.apps.length) {
      admin.initializeApp();
    }
    this.db = admin.firestore();
  }

  sanitizeDocId(filenameStem: string, dataset: number): string {
    // Remove extension, sanitize to alphanumeric + underscore
    const sanitized = filenameStem.replace(/[^a-zA-Z0-9_]/g, '_');
    return `doj_ds${dataset}_${sanitized}`;
  }

  async documentExists(docId: string): Promise<boolean> {
    try {
      const doc = await this.db.collection('documents').doc(docId).get();
      return doc.exists;
    } catch (error) {
      console.error(`Error checking document existence for ${docId}:`, error);
      return false;
    }
  }

  async getDocumentStatus(docId: string): Promise<'uploaded' | 'skipped' | 'error' | null> {
    try {
      const doc = await this.db.collection('documents').doc(docId).get();
      if (!doc.exists) {
        return null;
      }
      const data = doc.data();
      return data?.status || null;
    } catch (error) {
      console.error(`Error getting document status for ${docId}:`, error);
      return null;
    }
  }

  async createDocument(record: DocumentRecord): Promise<void> {
    await this.db.collection('documents').doc(record.docId).set(record);
  }

  async updateDocumentStatus(
    docId: string,
    status: 'uploaded' | 'skipped' | 'error',
    errorMessage?: string
  ): Promise<void> {
    const update: any = {
      status,
      ingestedAt: new Date().toISOString(),
    };
    if (errorMessage) {
      update.errorMessage = errorMessage;
    }
    await this.db.collection('documents').doc(docId).update(update);
  }

  async createIngestionRun(datasets: number[]): Promise<string> {
    const runId = uuidv4();
    const run: IngestionRun = {
      runId,
      startedAt: new Date().toISOString(),
      datasets,
      totalsUploaded: 0,
      totalsSkipped: 0,
      totalsErrors: 0,
      errors: [],
    };
    await this.db.collection('ingestion_runs').doc(runId).set(run);
    return runId;
  }

  async updateIngestionRun(
    runId: string,
    updates: Partial<IngestionRun>
  ): Promise<void> {
    await this.db.collection('ingestion_runs').doc(runId).update({
      ...updates,
      endedAt: updates.endedAt || new Date().toISOString(),
    });
  }

  async getCrawlState(datasetNumber: number): Promise<DatasetCrawlState | null> {
    try {
      const doc = await this.db
        .collection('dataset_crawl_state')
        .doc(`dataset_${datasetNumber}`)
        .get();
      if (!doc.exists) {
        return null;
      }
      return doc.data() as DatasetCrawlState;
    } catch (error) {
      console.error(`Error getting crawl state for dataset ${datasetNumber}:`, error);
      return null;
    }
  }

  async updateCrawlState(state: DatasetCrawlState): Promise<void> {
    await this.db
      .collection('dataset_crawl_state')
      .doc(`dataset_${state.datasetNumber}`)
      .set(state);
  }

  async getDocumentCountForDataset(dataset: number): Promise<number> {
    try {
      const snapshot = await this.db
        .collection('documents')
        .where('dataset', '==', dataset)
        .count()
        .get();
      return snapshot.data().count;
    } catch (error) {
      console.error(`Error getting document count for dataset ${dataset}:`, error);
      return 0;
    }
  }

  async getUploadedDocumentCountForDataset(dataset: number): Promise<number> {
    try {
      const snapshot = await this.db
        .collection('documents')
        .where('dataset', '==', dataset)
        .where('status', '==', 'uploaded')
        .count()
        .get();
      return snapshot.data().count;
    } catch (error) {
      console.error(`Error getting uploaded document count for dataset ${dataset}:`, error);
      return 0;
    }
  }
}
