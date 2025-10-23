"""
Example usage of the Intelligent Document Agent
Demonstrates different search modes and comparisons
"""

from agent import IntelligentAgent


def example_basic_search():
    """Example 1: Basic hybrid search"""
    print("\n" + "="*80)
    print("EXAMPLE 1: Basic Hybrid Search")
    print("="*80)

    agent = IntelligentAgent()

    # Search for documents
    query = "What is machine learning?"
    print(f"\nQuery: {query}")

    results = agent.hybrid_search(query, top_k=3)

    print(f"\nFound {len(results)} results:\n")
    for i, result in enumerate(results, 1):
        print(f"{i}. {result.title}")
        print(f"   Score: {result.score:.4f}")
        print(f"   Source: {result.source}")
        print(f"   Snippet: {result.snippet[:150]}...")
        print()


def example_comparison():
    """Example 2: Compare search methods"""
    print("\n" + "="*80)
    print("EXAMPLE 2: Compare Search Methods")
    print("="*80)

    agent = IntelligentAgent()

    query = "microservices and containerization"
    print(f"\nComparing search methods for: '{query}'\n")

    agent.compare_search_methods(query, top_k=3)


def example_elasticsearch_only():
    """Example 3: Elasticsearch only"""
    print("\n" + "="*80)
    print("EXAMPLE 3: Elasticsearch Only (Keyword-based)")
    print("="*80)

    agent = IntelligentAgent()

    query = "kubernetes cluster management"
    print(f"\nQuery: {query}\n")

    results = agent.search_elasticsearch(query, top_k=5)

    if results:
        print(f"Found {len(results)} results:\n")
        for i, result in enumerate(results, 1):
            print(f"{i}. {result.title} (score: {result.score:.2f})")
            print(f"   {result.snippet}\n")
    else:
        print("No results found or Elasticsearch not available.")


def example_semantic_only():
    """Example 4: Semantic search only"""
    print("\n" + "="*80)
    print("EXAMPLE 4: Semantic Search Only (Vector-based)")
    print("="*80)

    agent = IntelligentAgent()

    query = "How do I scale distributed systems?"
    print(f"\nQuery: {query}\n")

    results = agent.search_semantic(query, top_k=5)

    if results:
        print(f"Found {len(results)} results:\n")
        for i, result in enumerate(results, 1):
            print(f"{i}. {result.title} (similarity: {result.score:.4f})")
            print(f"   {result.snippet}\n")
    else:
        print("No results found or semantic search not available.")


def example_question_answering():
    """Example 5: Question answering with RAG"""
    print("\n" + "="*80)
    print("EXAMPLE 5: Question Answering (RAG)")
    print("="*80)

    agent = IntelligentAgent()

    questions = [
        "What is Kubernetes?",
        "How does containerization work?",
        "What are microservices?"
    ]

    for question in questions:
        print(f"\n{'─'*80}")
        print(f"Q: {question}")
        print(f"{'─'*80}")

        response = agent.answer_question(question, use_llm=False)

        print(f"\nA: {response['answer']}")

        print(f"\nSources used:")
        for method, results in [
            ('Elasticsearch', response['elasticsearch_results']),
            ('Semantic', response['semantic_results'])
        ]:
            if results:
                print(f"  {method}: {len(results)} documents")


def example_weighted_hybrid():
    """Example 6: Weighted hybrid search"""
    print("\n" + "="*80)
    print("EXAMPLE 6: Weighted Hybrid Search")
    print("="*80)

    agent = IntelligentAgent()

    query = "cloud storage solutions"

    # Try different weight combinations
    weight_configs = [
        (1.0, 0.0, "100% Elasticsearch"),
        (0.7, 0.3, "70% Elasticsearch, 30% Semantic"),
        (0.5, 0.5, "Equal weight"),
        (0.3, 0.7, "30% Elasticsearch, 70% Semantic"),
        (0.0, 1.0, "100% Semantic"),
    ]

    for es_weight, sem_weight, description in weight_configs:
        print(f"\n{description}")
        print("─" * 40)

        results = agent.hybrid_search(query, top_k=3, weights=(es_weight, sem_weight))

        for i, result in enumerate(results, 1):
            print(f"{i}. {result.title} (score: {result.score:.4f})")


def example_batch_queries():
    """Example 7: Batch query processing"""
    print("\n" + "="*80)
    print("EXAMPLE 7: Batch Query Processing")
    print("="*80)

    agent = IntelligentAgent()

    queries = [
        "distributed computing",
        "data pipeline architecture",
        "NoSQL databases",
        "API gateway patterns",
        "cloud security"
    ]

    print("\nProcessing multiple queries...\n")

    for i, query in enumerate(queries, 1):
        print(f"{i}. Query: '{query}'")

        results = agent.hybrid_search(query, top_k=2)

        if results:
            print(f"   Top result: {results[0].title} (score: {results[0].score:.4f})")
        else:
            print("   No results found")


def run_all_examples():
    """Run all examples"""
    print("\n" + "="*80)
    print("🤖 INTELLIGENT DOCUMENT AGENT - Example Usage")
    print("="*80)

    examples = [
        ("Basic Search", example_basic_search),
        ("Search Comparison", example_comparison),
        ("Elasticsearch Only", example_elasticsearch_only),
        ("Semantic Search Only", example_semantic_only),
        ("Question Answering", example_question_answering),
        ("Weighted Hybrid", example_weighted_hybrid),
        ("Batch Queries", example_batch_queries),
    ]

    print("\nAvailable examples:")
    for i, (name, _) in enumerate(examples, 1):
        print(f"{i}. {name}")
    print("0. Run all examples")

    choice = input("\nSelect example (0-7): ").strip()

    if choice == '0':
        for name, func in examples:
            try:
                func()
                input("\nPress Enter to continue to next example...")
            except Exception as e:
                print(f"\n✗ Error in {name}: {e}")
    elif choice.isdigit() and 1 <= int(choice) <= len(examples):
        name, func = examples[int(choice) - 1]
        try:
            func()
        except Exception as e:
            print(f"\n✗ Error: {e}")
    else:
        print("Invalid choice.")


if __name__ == "__main__":
    run_all_examples()
