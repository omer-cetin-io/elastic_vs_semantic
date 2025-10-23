"""
AI Agent for Intelligent Document Search and Q&A
Compares Elasticsearch (keyword-based) vs Semantic Search (embedding-based)
Implements RAG (Retrieval Augmented Generation) for answering questions
"""

import os
import json
import sqlite3
from typing import List, Dict, Tuple, Optional
from dataclasses import dataclass
from datetime import datetime
import numpy as np

# Vector search and embeddings
try:
    from sentence_transformers import SentenceTransformer
    import chromadb
    from chromadb.config import Settings
    VECTOR_SEARCH_AVAILABLE = True
except ImportError:
    VECTOR_SEARCH_AVAILABLE = False
    print("Warning: sentence-transformers or chromadb not installed. Semantic search disabled.")

# Elasticsearch
try:
    from elasticsearch import Elasticsearch
    ELASTICSEARCH_AVAILABLE = True
except ImportError:
    ELASTICSEARCH_AVAILABLE = False
    print("Warning: Elasticsearch not installed. Elastic search disabled.")

# LLM support (optional)
try:
    import openai
    LLM_AVAILABLE = True
except ImportError:
    LLM_AVAILABLE = False
    print("Note: OpenAI not installed. Using retrieval-only mode.")

from PyPDF2 import PdfReader
import re


@dataclass
class SearchResult:
    """Represents a search result"""
    title: str
    filename: str
    content: str
    score: float
    snippet: str
    source: str  # 'elasticsearch' or 'semantic'


class IntelligentAgent:
    """
    Intelligent agent that can:
    1. Search documents using both Elasticsearch and semantic search
    2. Answer questions using RAG (Retrieval Augmented Generation)
    3. Compare and rank results from different search methods
    """

    def __init__(
        self,
        pdf_directory: str = "wikipedia_pdfs",
        db_path: str = "wikipedia_search.db",
        es_host: str = "localhost:9200",
        es_index: str = "wikipedia_pdfs",
        vector_db_path: str = "./chroma_db",
        embedding_model: str = "all-MiniLM-L6-v2"
    ):
        self.pdf_directory = pdf_directory
        self.db_path = db_path
        self.es_host = es_host
        self.es_index = es_index
        self.vector_db_path = vector_db_path

        # Initialize components
        self.es = None
        self.embedding_model = None
        self.chroma_client = None
        self.collection = None

        # Initialize Elasticsearch
        if ELASTICSEARCH_AVAILABLE:
            try:
                self.es = Elasticsearch([es_host])
                if self.es.ping():
                    print(f"✓ Connected to Elasticsearch at {es_host}")
                else:
                    print(f"✗ Elasticsearch not responding at {es_host}")
                    self.es = None
            except Exception as e:
                print(f"✗ Elasticsearch connection error: {e}")
                self.es = None

        # Initialize semantic search
        if VECTOR_SEARCH_AVAILABLE:
            try:
                print(f"Loading embedding model: {embedding_model}")
                self.embedding_model = SentenceTransformer(embedding_model)

                # Initialize ChromaDB
                self.chroma_client = chromadb.Client(Settings(
                    persist_directory=vector_db_path,
                    anonymized_telemetry=False
                ))
                print("✓ Semantic search initialized")
            except Exception as e:
                print(f"✗ Semantic search initialization error: {e}")
                self.embedding_model = None

    def extract_text_from_pdf(self, pdf_path: str) -> Tuple[Optional[str], int]:
        """Extract text from PDF"""
        try:
            reader = PdfReader(pdf_path)
            text = ""
            for page in reader.pages:
                text += page.extract_text() + "\n"
            text = re.sub(r'\s+', ' ', text).strip()
            return text, len(reader.pages)
        except Exception as e:
            print(f"✗ PDF reading error ({pdf_path}): {e}")
            return None, 0

    def chunk_text(self, text: str, chunk_size: int = 500, overlap: int = 50) -> List[str]:
        """Split text into chunks for better retrieval"""
        words = text.split()
        chunks = []

        for i in range(0, len(words), chunk_size - overlap):
            chunk = ' '.join(words[i:i + chunk_size])
            if chunk:
                chunks.append(chunk)

        return chunks

    def index_documents(self, force_reindex: bool = False):
        """Index documents in both Elasticsearch and vector database"""
        if not os.path.exists(self.pdf_directory):
            print(f"✗ PDF directory not found: {self.pdf_directory}")
            return False

        pdf_files = [f for f in os.listdir(self.pdf_directory) if f.endswith('.pdf')]
        if not pdf_files:
            print(f"✗ No PDF files found in {self.pdf_directory}")
            return False

        print(f"📁 Found {len(pdf_files)} PDF files")

        # Prepare vector database
        if self.embedding_model:
            try:
                # Delete existing collection if force reindex
                if force_reindex:
                    try:
                        self.chroma_client.delete_collection(name="documents")
                        print("✓ Deleted existing vector collection")
                    except:
                        pass

                # Create or get collection
                self.collection = self.chroma_client.get_or_create_collection(
                    name="documents",
                    metadata={"description": "Wikipedia PDF documents"}
                )
                print("✓ Vector database ready")
            except Exception as e:
                print(f"✗ Vector database setup error: {e}")
                return False

        # Index each PDF
        success_count = 0
        all_documents = []
        all_embeddings = []
        all_metadatas = []
        all_ids = []

        for idx, pdf_file in enumerate(pdf_files):
            pdf_path = os.path.join(self.pdf_directory, pdf_file)
            print(f"📄 Processing [{idx+1}/{len(pdf_files)}]: {pdf_file}")

            # Extract text
            content, page_count = self.extract_text_from_pdf(pdf_path)
            if not content:
                continue

            # Extract title
            title = pdf_file.replace('.pdf', '').replace('_', ' ')
            title = re.sub(r'^\d+\s*', '', title)

            # Chunk the content
            chunks = self.chunk_text(content, chunk_size=500)
            print(f"  ✓ Created {len(chunks)} chunks")

            # Index in Elasticsearch
            if self.es:
                try:
                    doc = {
                        "title": title,
                        "content": content,
                        "filename": pdf_file,
                        "page_count": page_count,
                        "created_at": datetime.now()
                    }
                    response = self.es.index(index=self.es_index, body=doc)
                    print(f"  ✓ Elasticsearch indexed: {response['_id']}")
                except Exception as e:
                    print(f"  ✗ Elasticsearch indexing error: {e}")

            # Index in vector database
            if self.embedding_model and self.collection:
                for chunk_idx, chunk in enumerate(chunks):
                    doc_id = f"{pdf_file}_{chunk_idx}"
                    all_documents.append(chunk)
                    all_metadatas.append({
                        "title": title,
                        "filename": pdf_file,
                        "page_count": page_count,
                        "chunk_index": chunk_idx
                    })
                    all_ids.append(doc_id)

            success_count += 1

        # Batch add to ChromaDB
        if all_documents and self.collection:
            try:
                print(f"\n🔄 Creating embeddings for {len(all_documents)} chunks...")
                embeddings = self.embedding_model.encode(all_documents, show_progress_bar=True)

                # Add to collection in batches
                batch_size = 100
                for i in range(0, len(all_documents), batch_size):
                    batch_end = min(i + batch_size, len(all_documents))
                    self.collection.add(
                        documents=all_documents[i:batch_end],
                        embeddings=embeddings[i:batch_end].tolist(),
                        metadatas=all_metadatas[i:batch_end],
                        ids=all_ids[i:batch_end]
                    )
                print(f"  ✓ Vector database indexed: {len(all_documents)} chunks")
            except Exception as e:
                print(f"  ✗ Vector indexing error: {e}")

        print(f"\n✅ Indexing complete: {success_count}/{len(pdf_files)} PDFs")
        return success_count > 0

    def search_elasticsearch(self, query: str, top_k: int = 5) -> List[SearchResult]:
        """Search using Elasticsearch (keyword-based)"""
        if not self.es:
            return []

        try:
            es_query = {
                "query": {
                    "multi_match": {
                        "query": query,
                        "fields": ["title^2", "content"],
                        "type": "best_fields",
                        "fuzziness": "AUTO"
                    }
                },
                "highlight": {
                    "fields": {
                        "content": {
                            "fragment_size": 150,
                            "number_of_fragments": 1
                        }
                    }
                },
                "_source": ["title", "filename", "content", "page_count"],
                "size": top_k
            }

            response = self.es.search(index=self.es_index, body=es_query)

            results = []
            for hit in response['hits']['hits']:
                source = hit['_source']
                snippet = ""
                if 'highlight' in hit and 'content' in hit['highlight']:
                    snippet = hit['highlight']['content'][0]
                    snippet = re.sub(r'<[^>]+>', '', snippet)
                else:
                    snippet = source['content'][:200] + "..."

                results.append(SearchResult(
                    title=source['title'],
                    filename=source['filename'],
                    content=source['content'],
                    score=hit['_score'],
                    snippet=snippet,
                    source='elasticsearch'
                ))

            return results

        except Exception as e:
            print(f"✗ Elasticsearch search error: {e}")
            return []

    def search_semantic(self, query: str, top_k: int = 5) -> List[SearchResult]:
        """Search using semantic/vector search"""
        if not self.embedding_model or not self.collection:
            return []

        try:
            # Create query embedding
            query_embedding = self.embedding_model.encode(query)

            # Search in ChromaDB
            results = self.collection.query(
                query_embeddings=[query_embedding.tolist()],
                n_results=top_k,
                include=['documents', 'metadatas', 'distances']
            )

            search_results = []
            for i in range(len(results['documents'][0])):
                doc = results['documents'][0][i]
                metadata = results['metadatas'][0][i]
                distance = results['distances'][0][i]

                # Convert distance to similarity score (lower distance = higher score)
                score = 1 / (1 + distance)

                search_results.append(SearchResult(
                    title=metadata['title'],
                    filename=metadata['filename'],
                    content=doc,
                    score=score,
                    snippet=doc[:200] + "...",
                    source='semantic'
                ))

            return search_results

        except Exception as e:
            print(f"✗ Semantic search error: {e}")
            return []

    def hybrid_search(self, query: str, top_k: int = 5, weights: Tuple[float, float] = (0.5, 0.5)) -> List[SearchResult]:
        """Combine Elasticsearch and semantic search results"""
        es_weight, sem_weight = weights

        # Get results from both methods
        es_results = self.search_elasticsearch(query, top_k=top_k * 2)
        sem_results = self.search_semantic(query, top_k=top_k * 2)

        # Normalize scores
        if es_results:
            max_es_score = max(r.score for r in es_results)
            for r in es_results:
                r.score = (r.score / max_es_score) * es_weight

        if sem_results:
            max_sem_score = max(r.score for r in sem_results)
            for r in sem_results:
                r.score = (r.score / max_sem_score) * sem_weight

        # Combine and deduplicate by filename
        combined = {}
        for result in es_results + sem_results:
            if result.filename in combined:
                # Take the one with higher score
                if result.score > combined[result.filename].score:
                    combined[result.filename] = result
            else:
                combined[result.filename] = result

        # Sort by score and return top k
        ranked_results = sorted(combined.values(), key=lambda x: x.score, reverse=True)
        return ranked_results[:top_k]

    def answer_question(self, question: str, use_llm: bool = False) -> Dict:
        """Answer a question using RAG (Retrieval Augmented Generation)"""
        print(f"\n🤔 Question: {question}")
        print("=" * 60)

        # Retrieve relevant documents
        print("🔍 Searching for relevant information...")

        results = {
            'question': question,
            'elasticsearch_results': [],
            'semantic_results': [],
            'hybrid_results': [],
            'answer': None
        }

        # Get results from different methods
        if self.es:
            es_results = self.search_elasticsearch(question, top_k=3)
            results['elasticsearch_results'] = [
                {'title': r.title, 'score': r.score, 'snippet': r.snippet}
                for r in es_results
            ]
            print(f"  Elasticsearch: {len(es_results)} results")

        if self.embedding_model:
            sem_results = self.search_semantic(question, top_k=3)
            results['semantic_results'] = [
                {'title': r.title, 'score': r.score, 'snippet': r.snippet}
                for r in sem_results
            ]
            print(f"  Semantic search: {len(sem_results)} results")

        # Use hybrid search for the answer
        hybrid_results = self.hybrid_search(question, top_k=3)
        results['hybrid_results'] = [
            {'title': r.title, 'score': r.score, 'snippet': r.snippet}
            for r in hybrid_results
        ]

        if not hybrid_results:
            results['answer'] = "I couldn't find relevant information to answer this question."
            return results

        # Generate answer
        if use_llm and LLM_AVAILABLE:
            # Use LLM to generate answer
            context = "\n\n".join([
                f"Document: {r.title}\n{r.content[:500]}"
                for r in hybrid_results
            ])

            try:
                response = openai.ChatCompletion.create(
                    model="gpt-3.5-turbo",
                    messages=[
                        {"role": "system", "content": "You are a helpful assistant that answers questions based on provided context."},
                        {"role": "user", "content": f"Context:\n{context}\n\nQuestion: {question}\n\nAnswer:"}
                    ],
                    max_tokens=300
                )
                results['answer'] = response.choices[0].message.content
            except Exception as e:
                print(f"✗ LLM error: {e}")
                results['answer'] = self._generate_extractive_answer(hybrid_results, question)
        else:
            # Use extractive answer (just return relevant snippets)
            results['answer'] = self._generate_extractive_answer(hybrid_results, question)

        return results

    def _generate_extractive_answer(self, results: List[SearchResult], question: str) -> str:
        """Generate an extractive answer from search results"""
        if not results:
            return "No relevant information found."

        answer_parts = [
            "Based on the documents, here's what I found:\n"
        ]

        for i, result in enumerate(results[:3], 1):
            answer_parts.append(f"\n{i}. From '{result.title}':")
            answer_parts.append(f"   {result.snippet}")

        return "\n".join(answer_parts)

    def compare_search_methods(self, query: str, top_k: int = 5):
        """Compare Elasticsearch vs Semantic search side-by-side"""
        print(f"\n🔬 Comparing Search Methods for: '{query}'")
        print("=" * 80)

        # Elasticsearch results
        print("\n📊 ELASTICSEARCH (Keyword-based)")
        print("-" * 80)
        es_results = self.search_elasticsearch(query, top_k=top_k)
        if es_results:
            for i, result in enumerate(es_results, 1):
                print(f"{i}. {result.title} (score: {result.score:.2f})")
                print(f"   📁 {result.filename}")
                print(f"   💡 {result.snippet}")
                print()
        else:
            print("No results found.")

        # Semantic search results
        print("\n🧠 SEMANTIC SEARCH (Embedding-based)")
        print("-" * 80)
        sem_results = self.search_semantic(query, top_k=top_k)
        if sem_results:
            for i, result in enumerate(sem_results, 1):
                print(f"{i}. {result.title} (score: {result.score:.2f})")
                print(f"   📁 {result.filename}")
                print(f"   💡 {result.snippet}")
                print()
        else:
            print("No results found.")

        # Hybrid results
        print("\n🔀 HYBRID SEARCH (Combined)")
        print("-" * 80)
        hybrid_results = self.hybrid_search(query, top_k=top_k)
        if hybrid_results:
            for i, result in enumerate(hybrid_results, 1):
                print(f"{i}. {result.title} (score: {result.score:.2f})")
                print(f"   📁 {result.filename}")
                print(f"   💡 {result.snippet}")
                print()
        else:
            print("No results found.")

    def interactive_mode(self):
        """Interactive chat mode"""
        print("\n" + "="*80)
        print("🤖 INTELLIGENT DOCUMENT AGENT - Interactive Mode")
        print("="*80)
        print("\nAvailable commands:")
        print("  - Type a question to search and get answers")
        print("  - 'compare <query>' - Compare search methods")
        print("  - 'search <query>' - Quick search")
        print("  - 'exit' or 'quit' - Exit")
        print("\nReady! Ask me anything about the documents.")
        print("="*80)

        while True:
            try:
                user_input = input("\n💬 You: ").strip()

                if not user_input:
                    continue

                if user_input.lower() in ['exit', 'quit', 'q']:
                    print("\n👋 Goodbye!")
                    break

                if user_input.lower().startswith('compare '):
                    query = user_input[8:].strip()
                    self.compare_search_methods(query)

                elif user_input.lower().startswith('search '):
                    query = user_input[7:].strip()
                    results = self.hybrid_search(query, top_k=5)
                    print(f"\n🔍 Found {len(results)} results:")
                    for i, r in enumerate(results, 1):
                        print(f"{i}. {r.title} (score: {r.score:.2f})")
                        print(f"   {r.snippet}\n")

                else:
                    # Answer the question
                    result = self.answer_question(user_input)
                    print(f"\n🤖 Answer:\n{result['answer']}")

            except KeyboardInterrupt:
                print("\n\n👋 Goodbye!")
                break
            except Exception as e:
                print(f"\n✗ Error: {e}")


def main():
    """Main entry point"""
    print("="*80)
    print("🤖 INTELLIGENT DOCUMENT AGENT")
    print("Elasticsearch vs Semantic Search Comparison")
    print("="*80)

    # Create agent
    agent = IntelligentAgent()

    # Check if we need to index
    print("\nOptions:")
    print("1. Index documents (first time or re-index)")
    print("2. Search mode")
    print("3. Interactive mode")
    print("4. Compare search methods")

    choice = input("\nSelect option (1-4): ").strip()

    if choice == '1':
        print("\n📚 Indexing documents...")
        agent.index_documents(force_reindex=True)

    elif choice == '2':
        query = input("\nEnter your search query: ").strip()
        results = agent.hybrid_search(query, top_k=5)
        print(f"\n🔍 Found {len(results)} results:")
        for i, r in enumerate(results, 1):
            print(f"\n{i}. {r.title} (score: {r.score:.2f})")
            print(f"   📁 {r.filename}")
            print(f"   💡 {r.snippet}")

    elif choice == '3':
        agent.interactive_mode()

    elif choice == '4':
        query = input("\nEnter your search query: ").strip()
        agent.compare_search_methods(query)

    else:
        print("Invalid option. Exiting.")


if __name__ == "__main__":
    main()
