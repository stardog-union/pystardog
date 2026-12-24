"""
Interactive Voicebox example demonstrating the two-step query process.

This example shows how to:
1. Use Voicebox to ask natural language questions against your knowledge graph
2. Use pystardog to execute the generated SPARQL query on the same database

Key concepts demonstrated:
- A target says which connection and database a question runs on, and optionally
  which model
- When using pystardog directly, you must provide your own connection credentials

Requirements:
- pip install pystardog[cloud] rich
- A user API token from Stardog Cloud
- Stardog connection credentials for query execution

Run it without a connection id to list the connections you can use.
"""

import argparse
import os
from dataclasses import dataclass
from typing import Optional

import httpx
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.prompt import Prompt
from rich.syntax import Syntax
from rich.table import Table

import stardog
import stardog.cloud
import stardog.cloud.exceptions
import stardog.exceptions
from stardog.cloud import VoiceboxTarget
from stardog.cloud.api_v2 import ApiV2

# What Voicebox queries when the target has no named graphs. Without it, Stardog only
# looks at the default graph.
ALL_LOCAL_GRAPHS = "tag:stardog:api:context:local"


@dataclass
class StardogConfig:
    """Direct Stardog connection configuration."""

    endpoint: str
    username: str
    password: str


def get_stardog_config(args: argparse.Namespace) -> StardogConfig:
    """Get the direct connection from CLI args, which env vars can override."""
    return StardogConfig(
        endpoint=os.getenv("STARDOG_ENDPOINT", args.stardog_endpoint),
        username=os.getenv("STARDOG_USERNAME", args.stardog_username),
        password=os.getenv("STARDOG_PASSWORD", args.stardog_password),
    )


def display_connections(api: ApiV2, console: Console) -> None:
    """List the connections the token can use."""
    table = Table(title="Your connections", header_style="bold blue")
    for column in ("ID", "Name", "Endpoint", "Auth", "Workspace"):
        table.add_column(column, no_wrap=column == "ID")
    for connection in api.connections():
        table.add_row(
            connection.id,
            escape(connection.name),
            connection.endpoint,
            connection.auth,
            escape(connection.workspace.name or connection.workspace.type),
        )
    console.print(table)
    console.print("Run again with --connection-id and --database to ask questions.")


def execute_sparql_query(
    sparql_query: str,
    target: VoiceboxTarget,
    stardog_config: StardogConfig,
    console: Console,
) -> None:
    """Execute SPARQL query using direct Stardog connection."""
    graphs = target.named_graphs or [ALL_LOCAL_GRAPHS]
    try:
        with console.status("[bold blue]Executing query...", spinner="dots"):
            with stardog.Connection(
                target.database,
                endpoint=stardog_config.endpoint,
                username=stardog_config.username,
                password=stardog_config.password,
            ) as conn:
                results = conn.select(
                    sparql_query,
                    default_graph_uri=graphs,
                    named_graph_uri=graphs,  # for GRAPH patterns in the query
                    reasoning=target.reasoning is not False,  # on by default
                    schema=target.model,
                )
                if results:
                    results = stardog.SelectQueryResult(results)

        display_query_results(results, console)

    except stardog.exceptions.StardogException as e:
        console.print(f"[red]Query execution failed:[/red]")
        console.print(f"[red]  {e}[/red]")
        console.print(
            "[dim]  💡 Check your Stardog connection settings (CLI args or environment variables)[/dim]"
        )
    except Exception as e:
        console.print(f"[red]Error executing query:[/red]")
        console.print(f"[red]  {e}[/red]")


def display_query_results(results, console: Console) -> None:
    """Display SPARQL query results in a formatted table."""
    if results:
        console.print("\n[bold blue]Query Results:[/bold blue]")

        table = Table(show_header=True, header_style="bold blue")
        first_result = results[0]
        for var in first_result.keys():
            table.add_column(var)

        for result in results[:10]:  # Limit to first 10 results
            row = [str(result.get(var, "")) for var in first_result.keys()]
            table.add_row(*row)

        console.print(table)

        if len(results) > 10:
            console.print(f"[dim]... and {len(results) - 10} more results[/dim]")
    else:
        console.print("[dim]No results returned[/dim]")


def run_interactive_session(
    api: ApiV2,
    stardog_config: StardogConfig,
    conversation_id: Optional[str],
    console: Console,
) -> None:
    """Run the main interactive question-answer loop."""
    if conversation_id:
        console.print(f"[dim]Continuing conversation: {conversation_id}[/dim]")
    else:
        console.print("[dim]Starting new conversation[/dim]")

    console.print("\n[dim]Type 'quit' to exit or press Ctrl+C[/dim]\n")

    while True:
        try:
            question = Prompt.ask("[bold cyan]Enter your question[/bold cyan]").strip()

            if question.lower() in ["quit", "exit", "q"]:
                console.print("[yellow]Goodbye![/yellow]")
                break

            if not question:
                continue

            # Ask Voicebox
            with console.status("[bold green]Asking Voicebox...", spinner="dots"):
                answer = api.ask(question, conversation_id=conversation_id)

                if not conversation_id and answer.conversation_id:
                    console.print(
                        f"[dim]Conversation ID: {answer.conversation_id}[/dim]"
                    )

                conversation_id = answer.conversation_id

            if answer.success is False:
                console.print(
                    f"\n[red]Voicebox failed: {escape(answer.content)}[/red]\n"
                )
                continue

            # Display answer
            console.print(f"\n[bold green]Answer:[/bold green] ", end="")
            console.print(answer.content, highlight=False)

            if answer.interpreted_question:
                console.print(
                    f"[dim]Interpreted as:[/dim] {answer.interpreted_question}"
                )

            # Display and execute SPARQL query if available
            if answer.sparql_query:
                sparql_syntax = Syntax(
                    answer.sparql_query, "sparql", theme="monokai", line_numbers=True
                )
                console.print("\n[bold yellow]Generated SPARQL:[/bold yellow]")
                console.print(sparql_syntax)

                # Execute using direct Stardog connection (requires your configuration)
                execute_sparql_query(
                    answer.sparql_query,
                    api.target,
                    stardog_config,
                    console,
                )

            console.print()

        except KeyboardInterrupt:
            console.print("\n[yellow]Goodbye![/yellow]")
            break
        except stardog.cloud.exceptions.StardogCloudException as e:
            error_type = type(e).__name__
            console.print(f"[red]Stardog Cloud Error ({error_type}): {e}[/red]")
        except Exception as e:
            console.print(f"[red]Unexpected Error: {e}[/red]")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Interactive Voicebox example that demonstrates the two-step process: "
        "1) Use Voicebox to ask questions against your knowledge graph, "
        "2) Use pystardog to execute the generated SPARQL query using the same database."
    )
    parser.add_argument(
        "--conversation-id",
        help="Continue an existing conversation (if not provided, starts a new one)",
    )

    # Voicebox configuration
    parser.add_argument(
        "--token",
        default=os.getenv("VOICEBOX_API_TOKEN"),
        help="User API token (or set VOICEBOX_API_TOKEN env var)",
    )
    parser.add_argument(
        "--connection-id",
        default=os.getenv("VOICEBOX_CONNECTION_ID"),
        help="Connection to ask about (or set VOICEBOX_CONNECTION_ID env var). "
        "If not provided, your connections are listed.",
    )
    parser.add_argument(
        "--database",
        default=os.getenv("VOICEBOX_DATABASE"),
        help="Database to ask about (or set VOICEBOX_DATABASE env var)",
    )
    parser.add_argument(
        "--model",
        default=os.getenv("VOICEBOX_MODEL"),
        help="Model to use, if the database has several (or set VOICEBOX_MODEL env var)",
    )

    # Stardog configuration
    parser.add_argument(
        "--stardog-endpoint",
        default="https://express.stardog.cloud:5820",
        help="Stardog server endpoint (or set STARDOG_ENDPOINT env var, default: %(default)s)",
    )
    parser.add_argument(
        "--stardog-username",
        default="anonymous",
        help="Stardog username (or set STARDOG_USERNAME env var, default: %(default)s)",
    )
    parser.add_argument(
        "--stardog-password",
        default="anonymous",
        help="Stardog password (or set STARDOG_PASSWORD env var, default: %(default)s)",
    )

    args = parser.parse_args()
    if not args.token:
        parser.error("--token or the VOICEBOX_API_TOKEN env var is required")
    if args.connection_id and not args.database:
        parser.error("--connection-id needs --database")

    console = Console()

    console.print(
        Panel.fit(
            "🤖 [bold blue]Stardog Voicebox Interactive Example[/bold blue]",
            border_style="blue",
        )
    )

    with stardog.cloud.Client() as client:
        if not args.connection_id:
            try:
                display_connections(client.api_v2(token=args.token), console)
            except stardog.cloud.exceptions.StardogCloudException as e:
                error_type = type(e).__name__
                console.print(f"[red]Stardog Cloud Error ({error_type}): {e}[/red]")
            except httpx.HTTPError as e:
                console.print(f"[red]Could not reach Stardog Cloud: {e}[/red]")
            return

        target = VoiceboxTarget(
            connection_id=args.connection_id,
            database=args.database,
            model=args.model,
        )
        run_interactive_session(
            client.api_v2(token=args.token, target=target),
            get_stardog_config(args),
            args.conversation_id,
            console,
        )


if __name__ == "__main__":
    main()
