import * as wmill from 'windmill-client';

interface FormField {
  name: string;
  value: string;
}

interface DocumentConfig {
  templateId: string;  // Docuseal template ID
  output: string;
  fields: FormField[];
}

interface NotionTitle {
  plain_text: string;
  text: {
    content: string;
    link: null | string;
  };
  href: null | string;
  type: 'text';
  annotations: {
    bold: boolean;
    code: boolean;
    color: string;
    italic: boolean;
    underline: boolean;
    strikethrough: boolean;
  };
}

interface NotionRichText {
  plain_text: string;
}

interface NotionProperties {
  Name: {
    id: string;
    type: 'title';
    title: NotionTitle[];
  };
  Email: {
    id: string;
    type: 'email';
    email: string | null;
  };
  Status: {
    id: string;
    type: 'select';
    select: {
      id: string;
      name: string;
      color: string;
    } | null;
  };
  'WEG Name': {
    id: string;
    type: 'rich_text';
    rich_text: NotionRichText[];
  };
  Einheiten: {
    id: string;
    type: 'number';
    number: number | null;
  };
  'Preis pro Einheit': {
    id: string;
    type: 'number';
    number: number | null;
  };
  'Prozent für Renovierung': {
    id: string;
    type: 'number';
    number: number | null;
  };
  'Prozent für Schadensbegleitung': {
    id: string;
    type: 'number';
    number: number | null;
  };
}

interface NotionEntry {
  id: string;
  url: string;
  properties: NotionProperties;
  created_time: string;
  last_edited_time: string;
}

interface NotionInput {
  new_entries: NotionEntry[];
  modified_entries: NotionEntry[];
  total_changes: number;
}

interface DocusealTemplate {
  documents: {
    url: string;
  }[];
}

// Docuseal API functions
async function getDocusealTemplate(templateId: string, apiKey: string): Promise<ArrayBuffer> {
  // Template-Metadaten abrufen
  const templateResponse = await fetch(`https://signing.example.com/api/templates/${templateId}`, {
    headers: {
      'X-Auth-Token': `${apiKey}`
    }
  });
  
  if (!templateResponse.ok) {
    throw new Error(`Failed to get template metadata: ${templateResponse.statusText}`);
  }
  
  const templateData: DocusealTemplate = await templateResponse.json();
  const pdfUrl = templateData.documents[0]?.url;
  
  if (!pdfUrl) {
    throw new Error('No PDF URL found in template data');
  }
  
  // PDF-Datei herunterladen
  const pdfResponse = await fetch(pdfUrl);
  if (!pdfResponse.ok) {
    throw new Error(`Failed to download PDF: ${pdfResponse.statusText}`);
  }
  
  return await pdfResponse.arrayBuffer();
}

async function submitDocusealForSignature(
  templateId: string,
  apiKey: string,
  signerEmail: string,
  fields: { name: string, value: string }[],
  signerName: string
): Promise<string> {
  const response = await fetch('https://signing.example.com/api/submissions', {
    method: 'POST',
    headers: {
      'X-Auth-Token': apiKey,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify({
      template_id: templateId,
      send_email: false,
      submitters: [
        {
          role: "Erste Partei",
          email: "patricklenert@gmail.com",
          fields: fields.map(f => ({
            name: f.name,
            default_value: f.value,
            readonly: true
          }))
        },
        {
          role: "Zweite Partei",
          email: signerEmail,
          name: signerName
        }
      ]
    })
  });

  console.log("response", response)
  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(`Failed to create submission: ${response.statusText}. Details: ${errorText}`);
  }

  const data = await response.json();
  return data.id;
}

// Vereinfachte processPDF Funktion, da wir keine PDF-Manipulation mehr benötigen
async function processPDF(
  config: DocumentConfig,
  docusealApiKey: string,
  signerEmail: string,
  signerName: string
) {
  console.log(`Processing template ${config.templateId} for ${signerEmail}`);
  
  // Template validieren
  try {
    await getDocusealTemplate(config.templateId, docusealApiKey);
  } catch (error) {
    throw new Error(`Template validation failed: ${error.message}`);
  }
  
  // Direkt an Docuseal senden
  const submissionId = await submitDocusealForSignature(
    config.templateId,
    docusealApiKey,
    signerEmail,
    config.fields,
    signerName
  );
  
  console.log(`Submission created with ID: ${submissionId}`);
  return submissionId;
}

// Neue Funktion zum Versenden eines existierenden Docuseal-Dokuments
async function sendExistingDocusealSubmission(
  submissionId: string,
  apiKey: string,
  signerEmail: string
): Promise<void> {
  
  const response = await fetch(`https://signing.example.com/api/submissions/${submissionId}/send`, {
    method: 'POST',
    headers: {
      'X-Auth-Token': `${apiKey}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify({
      signers: [{
        email: signerEmail
      }]
    })
  });

  if (!response.ok) {
    throw new Error(`Failed to send submission: ${response.statusText}`);
  }
}

// Neue Funktion zum Löschen einer Docuseal Submission
async function deleteDocusealSubmission(
  submissionId: string,
  apiKey: string
): Promise<void> {
  const response = await fetch(`https://signing.example.com/api/submissions/${submissionId}`, {
    method: 'DELETE',
    headers: {
      'X-Auth-Token': `${apiKey}`
    }
  });

  if (!response.ok) {
    throw new Error(`Failed to delete submission: ${response.statusText}`);
  }
}

async function storeSubmissionIds(notionId: string, submissionIds: string[]) {
  const undbApiToken = await wmill.getResource('u/patricklenert/undb');
  
  const response = await fetch('https://undb.example.com/openapi/bases/Example/tables/sign/records', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Undb-Api-Token': undbApiToken.token
    },
    body: JSON.stringify({
      values: {
        notionId: notionId,
        submissionIds: submissionIds.join(',') // Store as comma-separated string
      }
    })
  });

  if (!response.ok) {
    throw new Error(`Failed to store submission IDs: ${response.statusText}`);
  }
}

async function getSubmissionIds(notionId: string): Promise<string[]> {
  const undbApiToken = await wmill.getResource('u/patricklenert/undb');
  
  const response = await fetch('https://undb.example.com/openapi/bases/Example/tables/sign/records', {
    headers: {
      'X-Undb-Api-Token': undbApiToken.token
    }
  });

  if (!response.ok) {
    throw new Error(`Failed to get submission IDs: ${response.statusText}`);
  }

  const data = await response.json();
  // Find the record with matching notionId
  const record = data.records?.find((record: any) => record.values.notionId === notionId);
  
  if (record) {
    const submissionIdsString = record.values.submissionIds;
    return submissionIdsString ? submissionIdsString.split(',') : [];
  }
  
  return [];
}

async function handleLeadUpdate(entry: NotionEntry, docusealApiKey: string): Promise<string[]> {
  const existingSubmissionIds = await getSubmissionIds(entry.id);
  if (existingSubmissionIds.length === 0) {
    throw new Error('Keine existierenden Docuseal Submission IDs gefunden');
  }
  
  // Lösche alte Submissions
  await Promise.all(existingSubmissionIds.map(id => deleteDocusealSubmission(id, docusealApiKey)));
  
  // Erstelle neue PDFs
  const newIds = await createAndUploadDocuments(entry, docusealApiKey);
  await storeSubmissionIds(entry.id, newIds);
  return newIds;
}

async function createAndUploadDocuments(entry: NotionEntry, docusealApiKey: string): Promise<string[]> {
  const documents = createDocumentConfigs(entry);
  const signerName = entry.properties.Name.title[0]?.plain_text || '';
  const ids = await Promise.all(
    documents.map(doc => processPDF(doc, docusealApiKey, '', signerName))
  );
  await storeSubmissionIds(entry.id, ids);
  return ids;
}

async function handleContractSending(entry: NotionEntry, docusealApiKey: string): Promise<string[]> {
  const submissionIds = await getSubmissionIds(entry.id);
  const clientEmail = entry.properties.Email.email;
  
  if (submissionIds.length === 0 || !clientEmail) {
    throw new Error('Fehlende Submission IDs oder Email-Adresse');
  }
  
  await Promise.all(
    submissionIds.map(id => console.log("Sending submission: ", id, " to", clientEmail))
    // submissionIds.map(id => sendExistingDocusealSubmission(id, docusealApiKey, clientEmail))
  );
  
  return submissionIds;
}

export async function main(input: NotionInput) {
  const docusealResource = await wmill.getResource('f/integrations/docuseal');
  const docusealApiKey = docusealResource.token;
  
  const isNewEntry = input.new_entries.length > 0;
  const entry = isNewEntry ? input.new_entries[0] : input.modified_entries[0];
  
  try {
    let submissionIds: string[] = [];
    let message = '';

    if (isNewEntry) {
      submissionIds = await createAndUploadDocuments(entry, docusealApiKey);
      message = 'PDFs created and uploaded to Docuseal';
    } else {
      const status = entry.properties.Status.select?.name;
      
      switch(status) {
        case 'Lead':
          submissionIds = await handleLeadUpdate(entry, docusealApiKey);
          message = 'PDFs updated in Docuseal';
          break;
        case 'Vertrag zugesendet':
          submissionIds = await handleContractSending(entry, docusealApiKey);
          message = 'Documents sent successfully';
          break;
        default:
          return { success: true, message: 'No action needed' };
      }
    }

    return { success: true, message, submissionIds };
  } catch (error) {
    console.error('Error processing PDFs:', error);
    throw error;
  }
}

// Angepasste createDocumentConfigs Funktion
function createDocumentConfigs(entry: NotionEntry): DocumentConfig[] {
  const clientName = entry.properties.Name.title[0]?.plain_text || '';
  const wegName = entry.properties['WEG Name'].rich_text[0]?.plain_text || '';
  const einheiten = entry.properties.Einheiten.number || 0;
  const pricePerUnit = entry.properties['Preis pro Einheit'].number || 0;
  const renovierungPercent = entry.properties['Prozent für Renovierung'].number || 0;
  const schadensPercent = entry.properties['Prozent für Schadensbegleitung'].number || 0;

  const currentDate = new Date().toLocaleDateString('de-DE');
  const startDate = new Date().toLocaleDateString('de-DE');
  const endDate = new Date(new Date().setFullYear(new Date().getFullYear() + 1)).toLocaleDateString('de-DE');

  return [
    {
      templateId: '3',
      output: 'vollmacht.pdf',
      fields: [
        { name: 'address', value: clientName },
        { name: 'name', value: wegName },
        { name: 'date1', value: currentDate },
        { name: 'date2', value: currentDate }
      ]
    },
    {
      templateId: '2',
      output: 'verwaltervertrag.pdf',
      fields: [
        { name: 'address', value: clientName },
        { name: 'start_date', value: startDate },
        { name: 'end_date', value: endDate },
        { name: 'price_unit', value: `${pricePerUnit}` }
      ]
    },
    {
      templateId: '1',
      output: 'leistungskatalog.pdf',
      fields: [
        { name: 'renovation_percent', value: `${renovierungPercent}` },
        { name: 'damage_percent', value: `${schadensPercent}` }
      ]
    }
  ];
}