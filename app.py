from apiflask import APIFlask

app = APIFlask(__name__, title='Adalat API', version='1.0')


@app.post('/documents/ocr')
def submit_document():
    return{200}

@app.get('/documents/{id}')
def get_document():
    return {200}

@app.get('/documents')
def get_documents():
    return {200}

@app.delete('/documents/{id}')
def delete_document():
    return {200}

@app.post('/sessions')
def create_chat_session():
    return {200}

@app.post('/sessions/{id}/messages')
def send_question():
    return {200}

@app.get('/sessions/{id}/messages')
def get_chat_history():
    return {200}
