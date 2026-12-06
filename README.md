How to use this project

-Download the project to your PC and open it in your code editor, I used IntelliJ.
-Start PostgreSQL and RabbitMQ on your local machine. The project will not start without them.
-Add your own API key in application.properties. The project supports multiple keys, so you can use OpenAI, Gemini, or any other provider you prefer. Without your own key, the agents will not run.
-Run the project from your editor. It is a manual run, there is no hosted link.
-Open Postman and send a POST request with your app idea, for example "Build a todo app". This starts the pipeline.
-After each stage, the project will pause and wait for you. You have to approve it in Postman to move to the next stage. For example, approve the requirements first, then it will go to architecture, then to code, then to testing.

<img width="191" height="150" alt="Sequence Diagram(Execution Flow)" src="https://github.com/user-attachments/assets/916775db-e223-4be3-94a8-a32fe376594e" />
<img width="250" height="300" alt="autosdlc_architecture_minimal" src="https://github.com/user-attachments/assets/4cd0dff0-6dd5-46f0-b13b-ebcb87093977" />
