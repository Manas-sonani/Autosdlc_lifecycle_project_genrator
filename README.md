AutoSDLC Factory - Automated SDLC Pipeline
An AI-powered platform that automates the SDLC from a single app idea to tested, ready-to-use code.

You give an idea, the system runs it through Business Analyst, Architect, Developer, and Tester agents. An Orchestrator manages the whole flow and you approve each stage before it moves to the next one.

Architecture
<img width="700" alt="autosdlc_architecture_minimal" src="https://github.com/user-attachments/assets/4cd0dff0-6dd5-46f0-b13b-ebcb87093977" />

Execution Flow
<img width="700" alt="Sequence Diagram(Execution Flow)" src="https://github.com/user-attachments/assets/916775db-e223-4be3-94a8-a32fe376594e" />

What It Does
Orchestrator: Controls the pipeline, manages state, and coordinates all agents using RabbitMQ.
Business Analyst Agent: Generates requirements, user stories, and acceptance criteria from your idea.
Architect Agent: Generates HLD / LLD, database schema, OpenAPI spec, and wireframes.
Developer Agent: Generates Spring Boot code based on the design.
Tester Agent: Generates test cases and test scripts for the generated code.
Local Common Knowledge Base: All agents refer to predefined templates and coding standards stored locally, so the output stays consistent.
Local Storage: All generated artifacts are stored locally in the file system.
Tech Stack
Java, Spring Boot, Hibernate, PostgreSQL, RabbitMQ, LLM APIs, Local File Storage

How To Use This Project
1. Download and open the project
Download the project to your PC and open it in your code editor. I used IntelliJ.

2. Start required services
Start PostgreSQL and RabbitMQ on your local machine. The project will not start without them.

3. Add your own API key
Add your API key in application.properties. The project supports multiple keys, so you can use OpenAI, Gemini, or any other provider you prefer. Without your own key, the agents will not run.

properties
llm.api.key=YOUR_API_KEY_HERE
llm.provider=openai
4. Run the project
Run the project from your editor. It is a manual run, there is no hosted link.

5. Send request from Postman
Open Postman and send a POST request with your app idea. This starts the pipeline.

http
POST http://localhost:8080/api/projects

{
"name":"Todo App",
"Description":"Build a todo app where user can add, edit, delete tasks"
}
6. Approve each stage
After each stage, the project will pause and wait for you. You have to approve it in Postman to move to the next stage.

For example, approve the requirements first, then it will go to architecture, then to code, then to testing.
