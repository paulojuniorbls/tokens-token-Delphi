unit uTokensTokenIntegraIA.LLM;

interface

uses
  System.SysUtils,
  System.Classes,
  System.Generics.Collections,
  System.JSON,
  System.Net.HttpClient,
  System.Net.URLClient;

const
  TOKENSTOKEN_DEFAULT_BASE_URL = 'https://painel.tokens-token.com/v1';
  TOKENSTOKEN_DEFAULT_MODEL    = 'claude-opus-5.5';
  TOKENSTOKEN_ENV_API_KEY      = 'tt-sua-chave-aqui';

type
  ETokensTokenLLMException = class(Exception)
  private
    FStatusCode: Integer;
    FRawResponse: string;
  public
    constructor CreateError(const AMessage: string; AStatusCode: Integer = 0;
      const ARawResponse: string = '');
    property StatusCode: Integer read FStatusCode;
    property RawResponse: string read FRawResponse;
  end;

  TTokensTokenLLMRole = (lrSystem, lrUser, lrAssistant, lrTool);

  TTokensTokenLLMToolCall = record
    Id: string;
    FunctionName: string;
    ArgumentsJSON: string;
    class function Create(const AId, AFunctionName, AArgumentsJSON: string): TTokensTokenLLMToolCall; static;
  end;

  TTokensTokenLLMMessage = record
    Role: TTokensTokenLLMRole;
    Content: string;
    Name: string;
    ToolCallId: string;
    ToolCalls: TArray<TTokensTokenLLMToolCall>;
    class function SystemMsg(const AContent: string): TTokensTokenLLMMessage; static;
    class function UserMsg(const AContent: string): TTokensTokenLLMMessage; static;
    class function AssistantMsg(const AContent: string): TTokensTokenLLMMessage; overload; static;
    class function AssistantMsg(const AContent: string;
      const AToolCalls: TArray<TTokensTokenLLMToolCall>): TTokensTokenLLMMessage; overload; static;
    class function ToolResultMsg(const AToolCallId, AFunctionName,
      AContent: string): TTokensTokenLLMMessage; static;
  end;

  TTokensTokenLLMToolDefinition = record
    Name: string;
    Description: string;
    ParametersSchemaJSON: string;
    class function Create(const AName, ADescription,
      AParametersSchemaJSON: string): TTokensTokenLLMToolDefinition; static;
  end;

  TTokensTokenLLMUsage = record
    PromptTokens: Integer;
    CompletionTokens: Integer;
    TotalTokens: Integer;
  end;

  TTokensTokenLLMResponse = record
    Id: string;
    Model: string;
    ReasoningContent: string;
    Content: string;
    FinishReason: string;
    ToolCalls: TArray<TTokensTokenLLMToolCall>;
    Usage: TTokensTokenLLMUsage;
    RawJSON: string;
    Aborted: Boolean;
    function HasToolCalls: Boolean;
    function ToAssistantMessage: TTokensTokenLLMMessage;
    function ExtractCodeBlock(const ALanguage: string = 'sql'): string;
  end;

  TTokensTokenLLMStreamChunkProc = reference to procedure(const ADelta: string; var AAbort: Boolean);
  TTokensTokenLLMStreamChunkEvent = procedure(Sender: TObject; const ADelta: string; var AAbort: Boolean) of object;

  /// <summary>
  ///   Cliente de integração com LLM compatível com o protocolo OpenAI Chat Completions.
  ///   Suporta modo síncrono (stream: false), streaming SSE (stream: true) e Tool Calling.
  /// </summary>
  TTokensTokenLLMClient = class
  private
    FApiKey: string;
    FBaseURL: string;
    FModel: string;
    FSystemPrompt: string;
    FConversationSummary: string;
    FTemperature: Double;
    FUseTemperature: Boolean;
    FMaxTokens: Integer;
    FConnectionTimeout: Integer;
    FSendTimeout: Integer;
    FResponseTimeout: Integer;
    FHistory: TList<TTokensTokenLLMMessage>;
    FTools: TList<TTokensTokenLLMToolDefinition>;
    FOnStreamChunk: TTokensTokenLLMStreamChunkEvent;

    procedure SetTemperature(const Value: Double);
    function BuildEndpointURL: string;
    function BuildModelsEndpointURL: string;
    function BuildCustomRequestPayload(const AMessages: TArray<TTokensTokenLLMMessage>;
      AStream, AIncludeTools: Boolean; AOverrideMaxTokens: Integer): TJSONObject;
    function BuildRequestPayload(const AMessages: TArray<TTokensTokenLLMMessage>;
      AStream: Boolean): TJSONObject;
    function ParseSyncResponse(const ARawJSON: string): TTokensTokenLLMResponse;
    function ExtractErrorMessage(const ARawBody: string; AStatusCode: Integer): string;
    class function RoleToString(ARole: TTokensTokenLLMRole): string; static;
  public
    constructor Create(const AApiKey: string = '';
      const AModel: string = TOKENSTOKEN_DEFAULT_MODEL;
      const ABaseURL: string = TOKENSTOKEN_DEFAULT_BASE_URL);
    destructor Destroy; override;

    // Registro de ferramentas (Function Calling / Tool Calling para consultas ao BD)
    procedure RegisterTool(const AName, ADescription, AParametersSchemaJSON: string);
    procedure ClearTools;

    // Gerenciamento de histórico de conversação (modo stateful)
    procedure ClearHistory;
    procedure AddMessage(const AMessage: TTokensTokenLLMMessage);
    procedure AddUserMessage(const AContent: string);
    procedure AddAssistantMessage(const AContent: string); overload;
    procedure AddAssistantMessage(const AResponse: TTokensTokenLLMResponse); overload;
    procedure AddToolResult(const AToolCallId, AFunctionName, AResultContent: string);
    function GetHistory: TArray<TTokensTokenLLMMessage>;
    procedure TruncateHistoryToCount(ACount: Integer);
    procedure ReplaceHistoryRangeWithTurn(AStartIndex: Integer;
      const AUserPrompt, AFinalAnswer: string);
    procedure CompactHistoryDeterministic(AMaxMessages: Integer = 16;
      AKeepRecentMessages: Integer = 10);
    function SummarizeConversationTurns(const APreviousSummary: string;
      const AOldMessages: TArray<TTokensTokenLLMMessage>): string;
    class function StripRedundantChartPayloads(const AContent: string): string; static;
    class function BuildDeterministicTurnsDigest(const AExistingSummary: string;
      const AOldMessages: TArray<TTokensTokenLLMMessage>;
      AMaxChars: Integer = 2200): string; static;
    class procedure FoldHistoryDeterministically(
      var AMessages: TArray<TTokensTokenLLMMessage>;
      var ASummary: string;
      out AFoldedOldMessages: TArray<TTokensTokenLLMMessage>;
      AMaxMessages: Integer = 16;
      AKeepRecentMessages: Integer = 10); overload; static;
    class procedure FoldHistoryDeterministically(
      var AMessages: TArray<TTokensTokenLLMMessage>;
      var ASummary: string;
      AMaxMessages: Integer = 16;
      AKeepRecentMessages: Integer = 10); overload; static;
    class function CompactMessagesHistory(const AMessages: TArray<TTokensTokenLLMMessage>;
      AMaxMessages: Integer = 20): TArray<TTokensTokenLLMMessage>; static;
    class function BuildCurrentDateContextBlock: string; static;

    // Chamada completa (stateless) recebendo array explícito de mensagens
    function SendChat(const AMessages: TArray<TTokensTokenLLMMessage>;
      AStream: Boolean = False;
      const AOnChunk: TTokensTokenLLMStreamChunkProc = nil): TTokensTokenLLMResponse;

    // Chamada usando o histórico interno (FHistory) e SystemPrompt
    function Chat(const AUserMessage: string;
      AStream: Boolean = False;
      const AOnChunk: TTokensTokenLLMStreamChunkProc = nil): TTokensTokenLLMResponse;

    // ContinueChat envia o FHistory atual (ex: após adicionar resultado de Tool Call)
    function ContinueChat(AStream: Boolean = False;
      const AOnChunk: TTokensTokenLLMStreamChunkProc = nil): TTokensTokenLLMResponse;

    // Atalhos rápidos sem manter histórico (one-shot)
    function Ask(const APrompt: string; const ASystemPrompt: string = ''): string;
    function AskStream(const APrompt: string;
      const AOnChunk: TTokensTokenLLMStreamChunkProc;
      const ASystemPrompt: string = ''): string;

    // Consulta os modelos disponíveis na API para a ApiKey atual (GET /models)
    function ListModels: TArray<string>;

    procedure ClearTemperature;

    property ApiKey: string read FApiKey write FApiKey;
    property BaseURL: string read FBaseURL write FBaseURL;
    property Model: string read FModel write FModel;
    property SystemPrompt: string read FSystemPrompt write FSystemPrompt;
    property ConversationSummary: string read FConversationSummary write FConversationSummary;
    property Temperature: Double read FTemperature write SetTemperature;
    property UseTemperature: Boolean read FUseTemperature write FUseTemperature;
    property MaxTokens: Integer read FMaxTokens write FMaxTokens;
    property ConnectionTimeout: Integer read FConnectionTimeout write FConnectionTimeout;
    property SendTimeout: Integer read FSendTimeout write FSendTimeout;
    property ResponseTimeout: Integer read FResponseTimeout write FResponseTimeout;
    property OnStreamChunk: TTokensTokenLLMStreamChunkEvent read FOnStreamChunk write FOnStreamChunk;
  end;

implementation

uses
  System.Math;

type
  /// <summary>
  ///   Stream receptor de SSE (Server-Sent Events) para processar chunks em tempo real
  ///   preservando limites de caracteres UTF-8 multibyte entre pacotes TCP.
  /// </summary>
  TTokensTokenSSEParserStream = class(TStream)
  private
    FOwner: TTokensTokenLLMClient;
    FRawStream: TMemoryStream;
    FLineBuffer: TBytes;
    FLineBufferLen: Integer;
    FResponseId: string;
    FResponseModel: string;
    FFinishReason: string;
    FFullReasoning: TStringBuilder;
    FFullContent: TStringBuilder;
    FInReasoningBlock: Boolean;
    FUsage: TTokensTokenLLMUsage;
    FToolCalls: TList<TTokensTokenLLMToolCall>;
    FOnChunkProc: TTokensTokenLLMStreamChunkProc;
    FOnChunkEvent: TTokensTokenLLMStreamChunkEvent;
    FAborted: Boolean;

    procedure EmitChunk(const AChunk: string);
    procedure AppendLineBytes(const ABytes: PByte; ACount: Integer);
    procedure ProcessLine(const ALine: string);
    procedure ProcessDataJSON(const AJsonText: string);
    procedure MergeToolCallDelta(AToolCallsArray: TJSONArray);
  public
    constructor Create(AOwner: TTokensTokenLLMClient;
      const AOnChunkProc: TTokensTokenLLMStreamChunkProc;
      AOnChunkEvent: TTokensTokenLLMStreamChunkEvent);
    destructor Destroy; override;

    function Read(var Buffer; Count: Longint): Longint; override;
    function Write(const Buffer; Count: Longint): Longint; override;
    function Seek(const Offset: Int64; Origin: TSeekOrigin): Int64; override;
    procedure FlushRemaining;

    function GetRawResponseString: string;
    function BuildResponse: TTokensTokenLLMResponse;
  end;

{ Helpers JSON seguros contra TJSONNull }

function JsonGetStr(AObj: TJSONObject; const AKey: string; const ADefault: string = ''): string;
var
  LVal: TJSONValue;
begin
  Result := ADefault;
  if AObj = nil then
    Exit;
  LVal := AObj.GetValue(AKey);
  if (LVal <> nil) and not (LVal is TJSONNull) then
    Result := LVal.Value;
end;

function JsonGetInt(AObj: TJSONObject; const AKey: string; ADefault: Integer = 0): Integer;
var
  LVal: TJSONValue;
begin
  Result := ADefault;
  if AObj = nil then
    Exit;
  LVal := AObj.GetValue(AKey);
  if (LVal <> nil) and not (LVal is TJSONNull) then
  begin
    if LVal is TJSONNumber then
      Result := TJSONNumber(LVal).AsInt
    else
      Result := StrToIntDef(LVal.Value, ADefault);
  end;
end;

function JsonGetObj(AObj: TJSONObject; const AKey: string): TJSONObject;
var
  LVal: TJSONValue;
begin
  Result := nil;
  if AObj = nil then
    Exit;
  LVal := AObj.GetValue(AKey);
  if LVal is TJSONObject then
    Result := TJSONObject(LVal);
end;

function JsonGetArr(AObj: TJSONObject; const AKey: string): TJSONArray;
var
  LVal: TJSONValue;
begin
  Result := nil;
  if AObj = nil then
    Exit;
  LVal := AObj.GetValue(AKey);
  if LVal is TJSONArray then
    Result := TJSONArray(LVal);
end;

{ ETokensTokenLLMException }

constructor ETokensTokenLLMException.CreateError(const AMessage: string;
  AStatusCode: Integer; const ARawResponse: string);
begin
  inherited Create(AMessage);
  FStatusCode := AStatusCode;
  FRawResponse := ARawResponse;
end;

{ TTokensTokenLLMToolCall }

class function TTokensTokenLLMToolCall.Create(const AId, AFunctionName,
  AArgumentsJSON: string): TTokensTokenLLMToolCall;
begin
  Result.Id := AId;
  Result.FunctionName := AFunctionName;
  Result.ArgumentsJSON := AArgumentsJSON;
end;

{ TTokensTokenLLMMessage }

class function TTokensTokenLLMMessage.SystemMsg(const AContent: string): TTokensTokenLLMMessage;
begin
  Result := Default(TTokensTokenLLMMessage);
  Result.Role := lrSystem;
  Result.Content := AContent;
end;

class function TTokensTokenLLMMessage.UserMsg(const AContent: string): TTokensTokenLLMMessage;
begin
  Result := Default(TTokensTokenLLMMessage);
  Result.Role := lrUser;
  Result.Content := AContent;
end;

class function TTokensTokenLLMMessage.AssistantMsg(const AContent: string): TTokensTokenLLMMessage;
begin
  Result := Default(TTokensTokenLLMMessage);
  Result.Role := lrAssistant;
  Result.Content := AContent;
end;

class function TTokensTokenLLMMessage.AssistantMsg(const AContent: string;
  const AToolCalls: TArray<TTokensTokenLLMToolCall>): TTokensTokenLLMMessage;
begin
  Result := Default(TTokensTokenLLMMessage);
  Result.Role := lrAssistant;
  Result.Content := AContent;
  Result.ToolCalls := AToolCalls;
end;

class function TTokensTokenLLMMessage.ToolResultMsg(const AToolCallId, AFunctionName,
  AContent: string): TTokensTokenLLMMessage;
begin
  Result := Default(TTokensTokenLLMMessage);
  Result.Role := lrTool;
  Result.ToolCallId := AToolCallId;
  Result.Name := AFunctionName;
  Result.Content := AContent;
end;

{ TTokensTokenLLMToolDefinition }

class function TTokensTokenLLMToolDefinition.Create(const AName, ADescription,
  AParametersSchemaJSON: string): TTokensTokenLLMToolDefinition;
begin
  Result.Name := AName;
  Result.Description := ADescription;
  Result.ParametersSchemaJSON := AParametersSchemaJSON;
end;

{ TTokensTokenLLMResponse }

function TTokensTokenLLMResponse.HasToolCalls: Boolean;
begin
  Result := Length(ToolCalls) > 0;
end;

function TTokensTokenLLMResponse.ToAssistantMessage: TTokensTokenLLMMessage;
begin
  Result := TTokensTokenLLMMessage.AssistantMsg(Content, ToolCalls);
end;

function TTokensTokenLLMResponse.ExtractCodeBlock(const ALanguage: string): string;
var
  LText, LFenceStart, LFenceGeneric: string;
  LStartIdx, LEndIdx, LLineBreakIdx: Integer;
begin
  LText := Content.Trim;
  if LText = '' then
    Exit('');

  LFenceStart := '```' + ALanguage.ToLower;
  LStartIdx := LText.ToLower.IndexOf(LFenceStart);
  if LStartIdx >= 0 then
  begin
    LStartIdx := LStartIdx + LFenceStart.Length;
    LLineBreakIdx := LText.IndexOf(#10, LStartIdx);
    if LLineBreakIdx >= 0 then
      LStartIdx := LLineBreakIdx + 1;
    LEndIdx := LText.IndexOf('```', LStartIdx);
    if LEndIdx >= 0 then
      Exit(LText.Substring(LStartIdx, LEndIdx - LStartIdx).Trim)
    else
      Exit(LText.Substring(LStartIdx).Trim);
  end;

  LFenceGeneric := '```';
  LStartIdx := LText.IndexOf(LFenceGeneric);
  if LStartIdx >= 0 then
  begin
    LStartIdx := LStartIdx + LFenceGeneric.Length;
    LLineBreakIdx := LText.IndexOf(#10, LStartIdx);
    if LLineBreakIdx >= 0 then
      LStartIdx := LLineBreakIdx + 1;
    LEndIdx := LText.IndexOf('```', LStartIdx);
    if LEndIdx >= 0 then
      Exit(LText.Substring(LStartIdx, LEndIdx - LStartIdx).Trim)
    else
      Exit(LText.Substring(LStartIdx).Trim);
  end;

  Result := LText;
end;

{ TTokensTokenSSEParserStream }

constructor TTokensTokenSSEParserStream.Create(AOwner: TTokensTokenLLMClient;
  const AOnChunkProc: TTokensTokenLLMStreamChunkProc;
  AOnChunkEvent: TTokensTokenLLMStreamChunkEvent);
begin
  inherited Create;
  FOwner := AOwner;
  FRawStream := TMemoryStream.Create;
  FFullReasoning := TStringBuilder.Create;
  FFullContent := TStringBuilder.Create;
  FToolCalls := TList<TTokensTokenLLMToolCall>.Create;
  FOnChunkProc := AOnChunkProc;
  FOnChunkEvent := AOnChunkEvent;
  FLineBufferLen := 0;
  FInReasoningBlock := False;
  FAborted := False;
end;

destructor TTokensTokenSSEParserStream.Destroy;
begin
  FToolCalls.Free;
  FFullContent.Free;
  FFullReasoning.Free;
  FRawStream.Free;
  inherited;
end;

procedure TTokensTokenSSEParserStream.EmitChunk(const AChunk: string);
var
  LAbort: Boolean;
begin
  if AChunk = '' then
    Exit;
  LAbort := False;
  if Assigned(FOnChunkProc) then
    FOnChunkProc(AChunk, LAbort);
  if (not LAbort) and Assigned(FOnChunkEvent) then
    FOnChunkEvent(FOwner, AChunk, LAbort);
  if LAbort then
  begin
    FAborted := True;
    Abort;
  end;
end;

procedure TTokensTokenSSEParserStream.AppendLineBytes(const ABytes: PByte; ACount: Integer);
begin
  if ACount <= 0 then
    Exit;
  if FLineBufferLen + ACount > Length(FLineBuffer) then
    SetLength(FLineBuffer, Max(256, (FLineBufferLen + ACount) * 2));
  Move(ABytes^, FLineBuffer[FLineBufferLen], ACount);
  Inc(FLineBufferLen, ACount);
end;

function TTokensTokenSSEParserStream.Read(var Buffer; Count: Longint): Longint;
begin
  Result := 0;
end;

function TTokensTokenSSEParserStream.Seek(const Offset: Int64; Origin: TSeekOrigin): Int64;
begin
  Result := FRawStream.Seek(Offset, Origin);
end;

function TTokensTokenSSEParserStream.Write(const Buffer; Count: Longint): Longint;
var
  LPtr: PByte;
  LIdx, LSegmentStart, LLineLen: Integer;
  LLine: string;
begin
  Result := Count;
  if Count <= 0 then
    Exit;

  FRawStream.WriteBuffer(Buffer, Count);

  LPtr := @Buffer;
  LSegmentStart := 0;
  for LIdx := 0 to Count - 1 do
  begin
    if PByte(LPtr + LIdx)^ = 10 then // '\n'
    begin
      AppendLineBytes(LPtr + LSegmentStart, LIdx - LSegmentStart);
      LLineLen := FLineBufferLen;
      if (LLineLen > 0) and (FLineBuffer[LLineLen - 1] = 13) then // '\r'
        Dec(LLineLen);

      if LLineLen > 0 then
        LLine := TEncoding.UTF8.GetString(FLineBuffer, 0, LLineLen)
      else
        LLine := '';

      FLineBufferLen := 0;
      LSegmentStart := LIdx + 1;

      ProcessLine(LLine);
    end;
  end;

  if LSegmentStart < Count then
    AppendLineBytes(LPtr + LSegmentStart, Count - LSegmentStart);
end;

procedure TTokensTokenSSEParserStream.FlushRemaining;
var
  LLineLen: Integer;
  LLine: string;
begin
  if FLineBufferLen > 0 then
  begin
    LLineLen := FLineBufferLen;
    if (LLineLen > 0) and (FLineBuffer[LLineLen - 1] = 13) then
      Dec(LLineLen);
    if LLineLen > 0 then
    begin
      LLine := TEncoding.UTF8.GetString(FLineBuffer, 0, LLineLen);
      FLineBufferLen := 0;
      ProcessLine(LLine);
    end;
    FLineBufferLen := 0;
  end;
  if FInReasoningBlock then
  begin
    FInReasoningBlock := False;
    EmitChunk(sLineBreak + sLineBreak);
  end;
end;

procedure TTokensTokenSSEParserStream.ProcessLine(const ALine: string);
var
  LTrimmed, LPayload: string;
begin
  LTrimmed := ALine.Trim;
  if (LTrimmed = '') or LTrimmed.StartsWith(':') then
    Exit;

  if LTrimmed.StartsWith('data:') then
  begin
    LPayload := LTrimmed.Substring(5).Trim;
    if (LPayload = '') or (LPayload = '[DONE]') then
      Exit;
    ProcessDataJSON(LPayload);
  end;
end;

procedure TTokensTokenSSEParserStream.MergeToolCallDelta(AToolCallsArray: TJSONArray);
var
  I, LIndex: Integer;
  LItem, LFuncObj: TJSONObject;
  LCurrent: TTokensTokenLLMToolCall;
  LId, LName, LArgsDelta: string;
begin
  if AToolCallsArray = nil then
    Exit;

  for I := 0 to AToolCallsArray.Count - 1 do
  begin
    if not (AToolCallsArray.Items[I] is TJSONObject) then
      Continue;
    LItem := TJSONObject(AToolCallsArray.Items[I]);
    LIndex := JsonGetInt(LItem, 'index', I);

    while FToolCalls.Count <= LIndex do
      FToolCalls.Add(Default(TTokensTokenLLMToolCall));

    LCurrent := FToolCalls[LIndex];
    LId := JsonGetStr(LItem, 'id');
    if LId <> '' then
      LCurrent.Id := LId;

    LFuncObj := JsonGetObj(LItem, 'function');
    if LFuncObj <> nil then
    begin
      LName := JsonGetStr(LFuncObj, 'name');
      if LName <> '' then
        LCurrent.FunctionName := LCurrent.FunctionName + LName;
      LArgsDelta := JsonGetStr(LFuncObj, 'arguments');
      if LArgsDelta <> '' then
        LCurrent.ArgumentsJSON := LCurrent.ArgumentsJSON + LArgsDelta;
    end;

    FToolCalls[LIndex] := LCurrent;
  end;
end;

procedure TTokensTokenSSEParserStream.ProcessDataJSON(const AJsonText: string);
var
  LRootVal: TJSONValue;
  LRoot, LChoice, LDelta, LUsageObj: TJSONObject;
  LChoices, LDeltaTools: TJSONArray;
  LReasoningDelta, LContentDelta, LReason: string;
begin
  LRootVal := TJSONObject.ParseJSONValue(AJsonText);
  if LRootVal = nil then
    Exit;
  try
    if not (LRootVal is TJSONObject) then
      Exit;
    LRoot := TJSONObject(LRootVal);

    if FResponseId = '' then
      FResponseId := JsonGetStr(LRoot, 'id');
    if FResponseModel = '' then
      FResponseModel := JsonGetStr(LRoot, 'model');

    LUsageObj := JsonGetObj(LRoot, 'usage');
    if LUsageObj <> nil then
    begin
      FUsage.PromptTokens := JsonGetInt(LUsageObj, 'prompt_tokens', FUsage.PromptTokens);
      FUsage.CompletionTokens := JsonGetInt(LUsageObj, 'completion_tokens', FUsage.CompletionTokens);
      FUsage.TotalTokens := JsonGetInt(LUsageObj, 'total_tokens', FUsage.TotalTokens);
    end;

    LChoices := JsonGetArr(LRoot, 'choices');
    if (LChoices = nil) or (LChoices.Count = 0) or not (LChoices.Items[0] is TJSONObject) then
      Exit;

    LChoice := TJSONObject(LChoices.Items[0]);
    LReason := JsonGetStr(LChoice, 'finish_reason');
    if LReason <> '' then
      FFinishReason := LReason;

    LDelta := JsonGetObj(LChoice, 'delta');
    if LDelta = nil then
      Exit;

    LDeltaTools := JsonGetArr(LDelta, 'tool_calls');
    if LDeltaTools <> nil then
      MergeToolCallDelta(LDeltaTools);

    LReasoningDelta := JsonGetStr(LDelta, 'reasoning_content');
    if LReasoningDelta = '' then
      LReasoningDelta := JsonGetStr(LDelta, 'thinking');

    if LReasoningDelta <> '' then
    begin
      FFullReasoning.Append(LReasoningDelta);
      if not FInReasoningBlock then
      begin
        FInReasoningBlock := True;
        EmitChunk('[Pensamento] ');
      end;
      EmitChunk(LReasoningDelta);
    end;

    LContentDelta := JsonGetStr(LDelta, 'content');
    if LContentDelta <> '' then
    begin
      if FInReasoningBlock then
      begin
        FInReasoningBlock := False;
        EmitChunk(sLineBreak + sLineBreak);
      end;
      FFullContent.Append(LContentDelta);
      EmitChunk(LContentDelta);
    end;
  finally
    LRootVal.Free;
  end;
end;

function TTokensTokenSSEParserStream.GetRawResponseString: string;
var
  LBytes: TBytes;
begin
  if FRawStream.Size = 0 then
    Exit('');
  SetLength(LBytes, FRawStream.Size);
  FRawStream.Position := 0;
  FRawStream.ReadBuffer(LBytes[0], Length(LBytes));
  Result := TEncoding.UTF8.GetString(LBytes);
end;

function TTokensTokenSSEParserStream.BuildResponse: TTokensTokenLLMResponse;
begin
  Result := Default(TTokensTokenLLMResponse);
  Result.Id := FResponseId;
  Result.Model := FResponseModel;
  Result.ReasoningContent := FFullReasoning.ToString;
  Result.Content := FFullContent.ToString;
  Result.FinishReason := FFinishReason;
  Result.ToolCalls := FToolCalls.ToArray;
  Result.Usage := FUsage;
  Result.RawJSON := GetRawResponseString;
  Result.Aborted := FAborted;
end;

{ TTokensTokenLLMClient }

constructor TTokensTokenLLMClient.Create(const AApiKey, AModel, ABaseURL: string);
begin
  inherited Create;
  FHistory := TList<TTokensTokenLLMMessage>.Create;
  FTools := TList<TTokensTokenLLMToolDefinition>.Create;

  if AApiKey.Trim <> '' then
    FApiKey := AApiKey.Trim
  else
    FApiKey := GetEnvironmentVariable(TOKENSTOKEN_ENV_API_KEY).Trim;

  if AModel.Trim <> '' then
    FModel := AModel.Trim
  else
    FModel := TOKENSTOKEN_DEFAULT_MODEL;

  if ABaseURL.Trim <> '' then
    FBaseURL := ABaseURL.Trim
  else
    FBaseURL := TOKENSTOKEN_DEFAULT_BASE_URL;

  FTemperature := 0.0;
  FUseTemperature := False;
  FMaxTokens := 0;
  FConnectionTimeout := 120000;
  FSendTimeout := 300000;
  FResponseTimeout := 600000;
end;

destructor TTokensTokenLLMClient.Destroy;
begin
  FTools.Free;
  FHistory.Free;
  inherited;
end;

procedure TTokensTokenLLMClient.SetTemperature(const Value: Double);
begin
  FTemperature := Value;
  FUseTemperature := True;
end;

procedure TTokensTokenLLMClient.ClearTemperature;
begin
  FUseTemperature := False;
end;

class function TTokensTokenLLMClient.RoleToString(ARole: TTokensTokenLLMRole): string;
begin
  case ARole of
    lrSystem:    Result := 'system';
    lrUser:      Result := 'user';
    lrAssistant: Result := 'assistant';
    lrTool:      Result := 'tool';
  else
    Result := 'user';
  end;
end;

class function TTokensTokenLLMClient.BuildCurrentDateContextBlock: string;
const
  DIAS_SEMANA: array[1..7] of string = (
    'Domingo', 'Segunda-feira', 'Terça-feira', 'Quarta-feira',
    'Quinta-feira', 'Sexta-feira', 'Sábado'
  );
  MESES_ANO: array[1..12] of string = (
    'Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho',
    'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro'
  );
var
  LNow: TDateTime;
  LYear, LMonth, LDay: Word;
begin
  LNow := Now;
  DecodeDate(LNow, LYear, LMonth, LDay);

  Result :=
    'CONTEXTO TEMPORAL ATUAL (REFERÊNCIA OFICIAL DE DATA/HORA):' + sLineBreak +
    Format('- Data e hora atual do sistema: %s (%s, %d de %s de %d | ISO: %s)',
      [FormatDateTime('dd/mm/yyyy hh:nn', LNow),
       DIAS_SEMANA[DayOfWeek(LNow)],
       LDay, MESES_ANO[LMonth], LYear,
       FormatDateTime('yyyy-mm-dd', LNow)]) + sLineBreak +
    Format('- Ano atual: %d | Mês atual: %d (%s)',
      [LYear, LMonth, MESES_ANO[LMonth]]) + sLineBreak +
    Format('- REGRA DE DATAS: Use SEMPRE esta data como referência para "hoje", "ontem", "este mês", "mês passado", "este ano" e sempre que o usuário citar apenas o mês sem informar o ano (assuma o ano atual %d, salvo quando o usuário pedir outro ano explicitamente).',
      [LYear]);
end;

function TTokensTokenLLMClient.BuildEndpointURL: string;
var
  LUrl: string;
begin
  LUrl := FBaseURL.Trim;
  while LUrl.EndsWith('/') do
    LUrl := LUrl.Substring(0, LUrl.Length - 1);

  if LUrl.ToLower.EndsWith('/chat/completions') then
    Result := LUrl
  else
    Result := LUrl + '/chat/completions';
end;

function TTokensTokenLLMClient.BuildModelsEndpointURL: string;
var
  LUrl: string;
begin
  LUrl := FBaseURL.Trim;
  while LUrl.EndsWith('/') do
    LUrl := LUrl.Substring(0, LUrl.Length - 1);

  if LUrl.ToLower.EndsWith('/chat/completions') then
    LUrl := LUrl.Substring(0, LUrl.Length - Length('/chat/completions'));

  while LUrl.EndsWith('/') do
    LUrl := LUrl.Substring(0, LUrl.Length - 1);

  if LUrl.ToLower.EndsWith('/models') then
    Result := LUrl
  else
    Result := LUrl + '/models';
end;

function TTokensTokenLLMClient.ListModels: TArray<string>;
var
  LHttp: THTTPClient;
  LHeaders: TNetHeaders;
  LHttpResp: IHTTPResponse;
  LRawBody, LModelId: string;
  LRootVal, LItemVal: TJSONValue;
  LRootObj, LItemObj: TJSONObject;
  LArr: TJSONArray;
  LNames: TStringList;
  I: Integer;
begin
  if FApiKey.Trim = '' then
    raise ETokensTokenLLMException.CreateError('API Key não informada para consultar os modelos.');

  LHttp := THTTPClient.Create;
  try
    LHttp.ConnectionTimeout := 10000;
    LHttp.SendTimeout := 10000;
    LHttp.ResponseTimeout := 15000;

    SetLength(LHeaders, 2);
    LHeaders[0] := TNameValuePair.Create('Authorization', 'Bearer ' + FApiKey.Trim);
    LHeaders[1] := TNameValuePair.Create('Accept', 'application/json');

    LHttpResp := LHttp.Get(BuildModelsEndpointURL, TStream(nil), LHeaders);
    LRawBody := LHttpResp.ContentAsString(TEncoding.UTF8);

    if LHttpResp.StatusCode >= 400 then
      raise ETokensTokenLLMException.CreateError(
        ExtractErrorMessage(LRawBody, LHttpResp.StatusCode),
        LHttpResp.StatusCode, LRawBody);

    LRootVal := TJSONObject.ParseJSONValue(LRawBody);
    if LRootVal = nil then
      raise ETokensTokenLLMException.CreateError(
        'Resposta inválida ao listar modelos (JSON malformado).', 0, LRawBody);
    try
      LArr := nil;
      if LRootVal is TJSONObject then
      begin
        LRootObj := TJSONObject(LRootVal);
        LArr := JsonGetArr(LRootObj, 'data');
        if LArr = nil then
          LArr := JsonGetArr(LRootObj, 'models');
      end
      else if LRootVal is TJSONArray then
        LArr := TJSONArray(LRootVal);

      if LArr = nil then
        Exit(nil);

      LNames := TStringList.Create;
      try
        LNames.CaseSensitive := False;
        LNames.Duplicates := dupIgnore;
        LNames.Sorted := True;

        for I := 0 to LArr.Count - 1 do
        begin
          LItemVal := LArr.Items[I];
          LModelId := '';
          if LItemVal is TJSONObject then
          begin
            LItemObj := TJSONObject(LItemVal);
            LModelId := JsonGetStr(LItemObj, 'id').Trim;
            if LModelId = '' then
              LModelId := JsonGetStr(LItemObj, 'name').Trim;
          end
          else if (LItemVal <> nil) and not (LItemVal is TJSONNull) then
            LModelId := LItemVal.Value.Trim;

          if LModelId <> '' then
            LNames.Add(LModelId);
        end;

        SetLength(Result, LNames.Count);
        for I := 0 to LNames.Count - 1 do
          Result[I] := LNames[I];
      finally
        LNames.Free;
      end;
    finally
      LRootVal.Free;
    end;
  finally
    LHttp.Free;
  end;
end;

procedure TTokensTokenLLMClient.RegisterTool(const AName, ADescription,
  AParametersSchemaJSON: string);
var
  I: Integer;
begin
  for I := 0 to FTools.Count - 1 do
  begin
    if SameText(FTools[I].Name, AName) then
    begin
      FTools[I] := TTokensTokenLLMToolDefinition.Create(AName, ADescription, AParametersSchemaJSON);
      Exit;
    end;
  end;
  FTools.Add(TTokensTokenLLMToolDefinition.Create(AName, ADescription, AParametersSchemaJSON));
end;

procedure TTokensTokenLLMClient.ClearTools;
begin
  FTools.Clear;
end;

procedure TTokensTokenLLMClient.ClearHistory;
begin
  FHistory.Clear;
  FConversationSummary := '';
end;

procedure TTokensTokenLLMClient.AddMessage(const AMessage: TTokensTokenLLMMessage);
begin
  FHistory.Add(AMessage);
end;

procedure TTokensTokenLLMClient.AddUserMessage(const AContent: string);
begin
  FHistory.Add(TTokensTokenLLMMessage.UserMsg(AContent));
end;

procedure TTokensTokenLLMClient.AddAssistantMessage(const AContent: string);
begin
  FHistory.Add(TTokensTokenLLMMessage.AssistantMsg(AContent));
end;

procedure TTokensTokenLLMClient.AddAssistantMessage(const AResponse: TTokensTokenLLMResponse);
begin
  FHistory.Add(AResponse.ToAssistantMessage);
end;

procedure TTokensTokenLLMClient.AddToolResult(const AToolCallId, AFunctionName,
  AResultContent: string);
begin
  FHistory.Add(TTokensTokenLLMMessage.ToolResultMsg(AToolCallId, AFunctionName, AResultContent));
end;

function TTokensTokenLLMClient.GetHistory: TArray<TTokensTokenLLMMessage>;
begin
  Result := FHistory.ToArray;
end;

procedure TTokensTokenLLMClient.TruncateHistoryToCount(ACount: Integer);
begin
  if ACount < 0 then
    ACount := 0;
  while FHistory.Count > ACount do
    FHistory.Delete(FHistory.Count - 1);
end;

procedure TTokensTokenLLMClient.ReplaceHistoryRangeWithTurn(AStartIndex: Integer;
  const AUserPrompt, AFinalAnswer: string);
begin
  TruncateHistoryToCount(AStartIndex);
  if (AUserPrompt.Trim <> '') and (AFinalAnswer.Trim <> '') then
  begin
    FHistory.Add(TTokensTokenLLMMessage.UserMsg(AUserPrompt));
    FHistory.Add(TTokensTokenLLMMessage.AssistantMsg(AFinalAnswer));
  end;
end;

class function TTokensTokenLLMClient.StripRedundantChartPayloads(const AContent: string): string;
var
  LText, LLower, LBlockRaw, LTitle, LReplacement: string;
  LFencePos, LLineEnd, LClosePos, LSearchFrom: Integer;
  LChartVal: TJSONValue;
  LTag: string;
begin
  LText := AContent;
  if LText.Trim = '' then
    Exit('');

  LSearchFrom := 0;
  while True do
  begin
    LLower := LText.ToLower;
    LFencePos := LLower.IndexOf('```chart', LSearchFrom);
    LTag := '```chart';
    if LFencePos < 0 then
    begin
      LFencePos := LLower.IndexOf('```grafico', LSearchFrom);
      LTag := '```grafico';
    end;
    if LFencePos < 0 then
      Break;

    LLineEnd := LText.IndexOf(#10, LFencePos + LTag.Length);
    if LLineEnd < 0 then
      Break;

    LClosePos := LText.IndexOf('```', LLineEnd + 1);
    if LClosePos < 0 then
      Break;

    LBlockRaw := LText.Substring(LLineEnd + 1, LClosePos - (LLineEnd + 1)).Trim;
    LTitle := '';
    LChartVal := TJSONObject.ParseJSONValue(LBlockRaw);
    if LChartVal <> nil then
    try
      if LChartVal is TJSONObject then
        LTitle := JsonGetStr(TJSONObject(LChartVal), 'title').Trim;
    finally
      LChartVal.Free;
    end;

    if LTitle <> '' then
      LReplacement := '[Gráfico exibido anteriormente: "' + LTitle + '"]'
    else
      LReplacement := '[Gráfico interativo exibido anteriormente]';

    LText := LText.Substring(0, LFencePos) + LReplacement +
      LText.Substring(LClosePos + 3);
    LSearchFrom := LFencePos + LReplacement.Length;
  end;

  Result := LText.Trim;
end;

class function TTokensTokenLLMClient.BuildDeterministicTurnsDigest(
  const AExistingSummary: string;
  const AOldMessages: TArray<TTokensTokenLLMMessage>;
  AMaxChars: Integer): string;

  function CollapseSingleLine(const AText: string; AMaxItemLen: Integer): string;
  var
    LClean: string;
    I: Integer;
    LSB: TStringBuilder;
    LPrevSpace: Boolean;
  begin
    LClean := StripRedundantChartPayloads(AText);
    LSB := TStringBuilder.Create(Min(LClean.Length, AMaxItemLen + 32));
    try
      LPrevSpace := False;
      for I := 1 to LClean.Length do
      begin
        if CharInSet(LClean[I], [#13, #10, #9, ' ']) then
        begin
          if (not LPrevSpace) and (LSB.Length > 0) then
          begin
            LSB.Append(' ');
            LPrevSpace := True;
          end;
        end
        else
        begin
          LSB.Append(LClean[I]);
          LPrevSpace := False;
        end;
      end;
      Result := LSB.ToString.Trim;
      if (AMaxItemLen > 0) and (Result.Length > AMaxItemLen) then
        Result := Result.Substring(0, AMaxItemLen).TrimRight + '...';
    finally
      LSB.Free;
    end;
  end;

var
  LLines: TStringList;
  LSB: TStringBuilder;
  I, LKeepTailStart: Integer;
  LQ, LA, LLine, LHeadBlock: string;
begin
  LLines := TStringList.Create;
  try
    if AExistingSummary.Trim <> '' then
    begin
      for LLine in AExistingSummary.Replace(#13#10, #10).Split([#10]) do
      begin
        if LLine.Trim <> '' then
          LLines.Add(LLine.Trim);
      end;
    end;

    I := 0;
    while I < Length(AOldMessages) do
    begin
      if AOldMessages[I].Role = lrUser then
      begin
        LQ := CollapseSingleLine(AOldMessages[I].Content, 220);
        LA := '';
        if (I + 1 < Length(AOldMessages)) and (AOldMessages[I + 1].Role = lrAssistant) then
        begin
          LA := CollapseSingleLine(AOldMessages[I + 1].Content, 320);
          Inc(I, 2);
        end
        else
          Inc(I);

        if LQ <> '' then
        begin
          if LA <> '' then
            LLines.Add('- Pergunta anterior: "' + LQ + '" -> Síntese: ' + LA)
          else
            LLines.Add('- Contexto do usuário: "' + LQ + '"');
        end;
      end
      else
        Inc(I);
    end;

    Result := LLines.Text.Trim;
    if (AMaxChars > 400) and (Result.Length > AMaxChars) and (LLines.Count > 3) then
    begin
      // Preserva as 2 primeiras linhas (escopo/premissas iniciais da conversa) + as mais recentes
      LHeadBlock := LLines[0] + sLineBreak + LLines[1];
      LSB := TStringBuilder.Create;
      try
        LKeepTailStart := LLines.Count;
        while LKeepTailStart > 2 do
        begin
          if (LHeadBlock.Length + LSB.Length + LLines[LKeepTailStart - 1].Length + 30) > AMaxChars then
            Break;
          Dec(LKeepTailStart);
          if LSB.Length = 0 then
            LSB.Insert(0, LLines[LKeepTailStart])
          else
            LSB.Insert(0, LLines[LKeepTailStart] + sLineBreak);
        end;

        if LKeepTailStart > 2 then
          Result := LHeadBlock + sLineBreak + '- [...turnos intermediários consolidados...]' +
            sLineBreak + LSB.ToString
        else
          Result := Result.Substring(0, AMaxChars);
      finally
        LSB.Free;
      end;
    end;
  finally
    LLines.Free;
  end;
end;

class procedure TTokensTokenLLMClient.FoldHistoryDeterministically(
  var AMessages: TArray<TTokensTokenLLMMessage>;
  var ASummary: string;
  out AFoldedOldMessages: TArray<TTokensTokenLLMMessage>;
  AMaxMessages, AKeepRecentMessages: Integer);
var
  LClean: TList<TTokensTokenLLMMessage>;
  LMsg, LAdjusted: TTokensTokenLLMMessage;
  LStartIdx, I, LRecentChartKeepFrom: Integer;
begin
  SetLength(AFoldedOldMessages, 0);
  if AMaxMessages < 4 then
    AMaxMessages := 4;
  if (AKeepRecentMessages < 2) or (AKeepRecentMessages > AMaxMessages) then
    AKeepRecentMessages := Max(2, AMaxMessages - 4);

  LClean := TList<TTokensTokenLLMMessage>.Create;
  try
    for LMsg in AMessages do
    begin
      if (LMsg.Role = lrUser) and (LMsg.Content.Trim <> '') then
        LClean.Add(TTokensTokenLLMMessage.UserMsg(LMsg.Content))
      else if (LMsg.Role = lrAssistant) and (Length(LMsg.ToolCalls) = 0) and
              (LMsg.Content.Trim <> '') then
        LClean.Add(TTokensTokenLLMMessage.AssistantMsg(LMsg.Content));
    end;

    // Nos turnos mais antigos (> últimos 2 pares = 4 mensagens), remove o JSON pesado de ```chart
    LRecentChartKeepFrom := Max(0, LClean.Count - 4);
    for I := 0 to LRecentChartKeepFrom - 1 do
    begin
      if LClean[I].Role = lrAssistant then
      begin
        LAdjusted := LClean[I];
        LAdjusted.Content := StripRedundantChartPayloads(LAdjusted.Content);
        LClean[I] := LAdjusted;
      end;
    end;

    if LClean.Count > AMaxMessages then
    begin
      LStartIdx := LClean.Count - AKeepRecentMessages;
      while (LStartIdx < LClean.Count) and (LClean[LStartIdx].Role <> lrUser) do
        Inc(LStartIdx);

      if LStartIdx > 0 then
      begin
        SetLength(AFoldedOldMessages, LStartIdx);
        for I := 0 to LStartIdx - 1 do
          AFoldedOldMessages[I] := LClean[I];

        ASummary := BuildDeterministicTurnsDigest(ASummary, AFoldedOldMessages);
      end;

      SetLength(AMessages, LClean.Count - LStartIdx);
      for I := LStartIdx to LClean.Count - 1 do
        AMessages[I - LStartIdx] := LClean[I];
    end
    else
      AMessages := LClean.ToArray;
  finally
    LClean.Free;
  end;
end;

class procedure TTokensTokenLLMClient.FoldHistoryDeterministically(
  var AMessages: TArray<TTokensTokenLLMMessage>;
  var ASummary: string;
  AMaxMessages, AKeepRecentMessages: Integer);
var
  LDummyFolded: TArray<TTokensTokenLLMMessage>;
begin
  FoldHistoryDeterministically(AMessages, ASummary, LDummyFolded,
    AMaxMessages, AKeepRecentMessages);
end;

procedure TTokensTokenLLMClient.CompactHistoryDeterministic(AMaxMessages,
  AKeepRecentMessages: Integer);
var
  LArr: TArray<TTokensTokenLLMMessage>;
  LSummary: string;
  LMsg: TTokensTokenLLMMessage;
begin
  LArr := FHistory.ToArray;
  LSummary := FConversationSummary;
  FoldHistoryDeterministically(LArr, LSummary, AMaxMessages, AKeepRecentMessages);
  FHistory.Clear;
  for LMsg in LArr do
    FHistory.Add(LMsg);
  FConversationSummary := LSummary;
end;

class function TTokensTokenLLMClient.CompactMessagesHistory(
  const AMessages: TArray<TTokensTokenLLMMessage>;
  AMaxMessages: Integer): TArray<TTokensTokenLLMMessage>;
var
  LClean: TList<TTokensTokenLLMMessage>;
  LMsg: TTokensTokenLLMMessage;
  LStartIdx, I: Integer;
begin
  LClean := TList<TTokensTokenLLMMessage>.Create;
  try
    for LMsg in AMessages do
    begin
      if (LMsg.Role = lrUser) and (LMsg.Content.Trim <> '') then
        LClean.Add(TTokensTokenLLMMessage.UserMsg(LMsg.Content))
      else if (LMsg.Role = lrAssistant) and (Length(LMsg.ToolCalls) = 0) and
              (LMsg.Content.Trim <> '') then
        LClean.Add(TTokensTokenLLMMessage.AssistantMsg(LMsg.Content));
    end;

    LStartIdx := 0;
    if (AMaxMessages > 0) and (LClean.Count > AMaxMessages) then
    begin
      LStartIdx := LClean.Count - AMaxMessages;
      // Garante que o histórico recortado comece sempre por uma mensagem do usuário
      while (LStartIdx < LClean.Count) and (LClean[LStartIdx].Role <> lrUser) do
        Inc(LStartIdx);
    end;

    SetLength(Result, LClean.Count - LStartIdx);
    for I := LStartIdx to LClean.Count - 1 do
      Result[I - LStartIdx] := LClean[I];
  finally
    LClean.Free;
  end;
end;

function TTokensTokenLLMClient.BuildCustomRequestPayload(
  const AMessages: TArray<TTokensTokenLLMMessage>;
  AStream, AIncludeTools: Boolean; AOverrideMaxTokens: Integer): TJSONObject;
var
  LMessagesArr, LToolCallsArr, LToolsArr: TJSONArray;
  LMsgObj, LToolCallObj, LFuncObj, LToolDefObj, LToolFuncObj: TJSONObject;
  LSchemaVal: TJSONValue;
  LMsg: TTokensTokenLLMMessage;
  LTC: TTokensTokenLLMToolCall;
  LToolDef: TTokensTokenLLMToolDefinition;
  LEffMaxTokens: Integer;
begin
  Result := TJSONObject.Create;
  try
    Result.AddPair('model', FModel);
    Result.AddPair('stream', TJSONBool.Create(AStream));

    if FUseTemperature then
      Result.AddPair('temperature', TJSONNumber.Create(FTemperature));

    if AOverrideMaxTokens > 0 then
      LEffMaxTokens := AOverrideMaxTokens
    else
      LEffMaxTokens := FMaxTokens;

    if LEffMaxTokens > 0 then
      Result.AddPair('max_tokens', TJSONNumber.Create(LEffMaxTokens));

    LMessagesArr := TJSONArray.Create;
    Result.AddPair('messages', LMessagesArr);

    for LMsg in AMessages do
    begin
      LMsgObj := TJSONObject.Create;
      LMessagesArr.AddElement(LMsgObj);

      LMsgObj.AddPair('role', RoleToString(LMsg.Role));

      if (LMsg.Role = lrAssistant) and (Length(LMsg.ToolCalls) > 0) and (LMsg.Content.Trim = '') then
        LMsgObj.AddPair('content', TJSONNull.Create)
      else
        LMsgObj.AddPair('content', LMsg.Content);

      if LMsg.Role = lrTool then
        LMsgObj.AddPair('tool_call_id', LMsg.ToolCallId)
      else if LMsg.Name <> '' then
        LMsgObj.AddPair('name', LMsg.Name);

      if (LMsg.Role = lrAssistant) and (Length(LMsg.ToolCalls) > 0) then
      begin
        LToolCallsArr := TJSONArray.Create;
        LMsgObj.AddPair('tool_calls', LToolCallsArr);
        for LTC in LMsg.ToolCalls do
        begin
          LToolCallObj := TJSONObject.Create;
          LToolCallsArr.AddElement(LToolCallObj);
          LToolCallObj.AddPair('id', LTC.Id);
          LToolCallObj.AddPair('type', 'function');

          LFuncObj := TJSONObject.Create;
          LToolCallObj.AddPair('function', LFuncObj);
          LFuncObj.AddPair('name', LTC.FunctionName);
          if LTC.ArgumentsJSON.Trim = '' then
            LFuncObj.AddPair('arguments', '{}')
          else
            LFuncObj.AddPair('arguments', LTC.ArgumentsJSON);
        end;
      end;
    end;

    if AIncludeTools and (FTools.Count > 0) then
    begin
      LToolsArr := TJSONArray.Create;
      Result.AddPair('tools', LToolsArr);

      for LToolDef in FTools do
      begin
        LToolDefObj := TJSONObject.Create;
        LToolsArr.AddElement(LToolDefObj);
        LToolDefObj.AddPair('type', 'function');

        LToolFuncObj := TJSONObject.Create;
        LToolDefObj.AddPair('function', LToolFuncObj);
        LToolFuncObj.AddPair('name', LToolDef.Name);
        if LToolDef.Description <> '' then
          LToolFuncObj.AddPair('description', LToolDef.Description);

        if LToolDef.ParametersSchemaJSON.Trim <> '' then
        begin
          LSchemaVal := TJSONObject.ParseJSONValue(LToolDef.ParametersSchemaJSON);
          if LSchemaVal = nil then
            raise ETokensTokenLLMException.CreateError(
              Format('JSON Schema inválido na tool "%s".', [LToolDef.Name]));
          LToolFuncObj.AddPair('parameters', LSchemaVal);
        end
        else
          LToolFuncObj.AddPair('parameters',
            TJSONObject.Create.AddPair('type', 'object'));
      end;
    end;
  except
    Result.Free;
    raise;
  end;
end;

function TTokensTokenLLMClient.BuildRequestPayload(
  const AMessages: TArray<TTokensTokenLLMMessage>; AStream: Boolean): TJSONObject;
begin
  Result := BuildCustomRequestPayload(AMessages, AStream, True, FMaxTokens);
end;

function TTokensTokenLLMClient.ParseSyncResponse(const ARawJSON: string): TTokensTokenLLMResponse;
var
  LRootVal: TJSONValue;
  LRoot, LChoice, LMessage, LUsageObj, LTCObj, LFuncObj: TJSONObject;
  LChoices, LToolCallsArr: TJSONArray;
  I: Integer;
  LToolCalls: TList<TTokensTokenLLMToolCall>;
begin
  Result := Default(TTokensTokenLLMResponse);
  Result.RawJSON := ARawJSON;

  LRootVal := TJSONObject.ParseJSONValue(ARawJSON);
  if LRootVal = nil then
    raise ETokensTokenLLMException.CreateError(
      'Resposta da API LLM não é um JSON válido.', 0, ARawJSON);
  try
    if not (LRootVal is TJSONObject) then
      raise ETokensTokenLLMException.CreateError(
        'Formato inesperado de resposta JSON da API LLM.', 0, ARawJSON);

    LRoot := TJSONObject(LRootVal);
    Result.Id := JsonGetStr(LRoot, 'id');
    Result.Model := JsonGetStr(LRoot, 'model');

    LUsageObj := JsonGetObj(LRoot, 'usage');
    if LUsageObj <> nil then
    begin
      Result.Usage.PromptTokens := JsonGetInt(LUsageObj, 'prompt_tokens');
      Result.Usage.CompletionTokens := JsonGetInt(LUsageObj, 'completion_tokens');
      Result.Usage.TotalTokens := JsonGetInt(LUsageObj, 'total_tokens');
    end;

    LChoices := JsonGetArr(LRoot, 'choices');
    if (LChoices = nil) or (LChoices.Count = 0) or not (LChoices.Items[0] is TJSONObject) then
      Exit;

    LChoice := TJSONObject(LChoices.Items[0]);
    Result.FinishReason := JsonGetStr(LChoice, 'finish_reason');

    LMessage := JsonGetObj(LChoice, 'message');
    if LMessage = nil then
      Exit;

    Result.ReasoningContent := JsonGetStr(LMessage, 'reasoning_content');
    if Result.ReasoningContent = '' then
      Result.ReasoningContent := JsonGetStr(LMessage, 'thinking');
    Result.Content := JsonGetStr(LMessage, 'content');

    LToolCallsArr := JsonGetArr(LMessage, 'tool_calls');
    if (LToolCallsArr <> nil) and (LToolCallsArr.Count > 0) then
    begin
      LToolCalls := TList<TTokensTokenLLMToolCall>.Create;
      try
        for I := 0 to LToolCallsArr.Count - 1 do
        begin
          if not (LToolCallsArr.Items[I] is TJSONObject) then
            Continue;
          LTCObj := TJSONObject(LToolCallsArr.Items[I]);
          LFuncObj := JsonGetObj(LTCObj, 'function');
          if LFuncObj <> nil then
          begin
            LToolCalls.Add(TTokensTokenLLMToolCall.Create(
              JsonGetStr(LTCObj, 'id'),
              JsonGetStr(LFuncObj, 'name'),
              JsonGetStr(LFuncObj, 'arguments')
            ));
          end;
        end;
        Result.ToolCalls := LToolCalls.ToArray;
      finally
        LToolCalls.Free;
      end;
    end;
  finally
    LRootVal.Free;
  end;
end;

function TTokensTokenLLMClient.ExtractErrorMessage(const ARawBody: string;
  AStatusCode: Integer): string;
var
  LRootVal: TJSONValue;
  LRoot, LErrObj: TJSONObject;
  LMsg: string;
begin
  LMsg := '';
  if ARawBody.Trim <> '' then
  begin
    LRootVal := TJSONObject.ParseJSONValue(ARawBody);
    if LRootVal <> nil then
    begin
      try
        if LRootVal is TJSONObject then
        begin
          LRoot := TJSONObject(LRootVal);
          LErrObj := JsonGetObj(LRoot, 'error');
          if LErrObj <> nil then
            LMsg := JsonGetStr(LErrObj, 'message')
          else
            LMsg := JsonGetStr(LRoot, 'message');
        end;
      finally
        LRootVal.Free;
      end;
    end;
  end;

  if LMsg = '' then
  begin
    if ARawBody.Trim <> '' then
      LMsg := ARawBody.Trim
    else
      LMsg := 'Erro desconhecido na comunicação com o LLM.';
  end;

  Result := Format('Erro HTTP %d na API LLM: %s', [AStatusCode, LMsg]);
end;

function TTokensTokenLLMClient.SendChat(const AMessages: TArray<TTokensTokenLLMMessage>;
  AStream: Boolean; const AOnChunk: TTokensTokenLLMStreamChunkProc): TTokensTokenLLMResponse;
var
  LHttp: THTTPClient;
  LHeaders: TNetHeaders;
  LPayloadObj: TJSONObject;
  LRequestBytes: TBytes;
  LRequestStream: TBytesStream;
  LHttpResp: IHTTPResponse;
  LSSEStream: TTokensTokenSSEParserStream;
  LRawBody: string;
begin
  if FApiKey.Trim = '' then
    raise ETokensTokenLLMException.CreateError(
      Format('API Key não informada. Configure a propriedade ApiKey ou a variável de ambiente %s.',
        [TOKENSTOKEN_ENV_API_KEY]));

  if Length(AMessages) = 0 then
    raise ETokensTokenLLMException.CreateError('A lista de mensagens não pode estar vazia.');

  LPayloadObj := BuildRequestPayload(AMessages, AStream);
  try
    LRequestBytes := TEncoding.UTF8.GetBytes(LPayloadObj.ToJSON);
  finally
    LPayloadObj.Free;
  end;

  LHttp := THTTPClient.Create;
  try
    LHttp.ConnectionTimeout := FConnectionTimeout;
    LHttp.SendTimeout := FSendTimeout;
    LHttp.ResponseTimeout := FResponseTimeout;

    if AStream then
    begin
      SetLength(LHeaders, 3);
      LHeaders[0] := TNameValuePair.Create('Authorization', 'Bearer ' + FApiKey);
      LHeaders[1] := TNameValuePair.Create('Content-Type', 'application/json');
      LHeaders[2] := TNameValuePair.Create('Accept', 'text/event-stream');
    end
    else
    begin
      SetLength(LHeaders, 2);
      LHeaders[0] := TNameValuePair.Create('Authorization', 'Bearer ' + FApiKey);
      LHeaders[1] := TNameValuePair.Create('Content-Type', 'application/json');
    end;

    LRequestStream := TBytesStream.Create(LRequestBytes);
    try
      if AStream then
      begin
        LSSEStream := TTokensTokenSSEParserStream.Create(Self, AOnChunk, FOnStreamChunk);
        try
          try
            LHttpResp := LHttp.Post(BuildEndpointURL, LRequestStream, LSSEStream, LHeaders);
            LSSEStream.FlushRemaining;
          except
            on EAbort do
            begin
              Result := LSSEStream.BuildResponse;
              Exit;
            end;
          end;

          if LHttpResp.StatusCode >= 400 then
          begin
            LRawBody := LSSEStream.GetRawResponseString;
            raise ETokensTokenLLMException.CreateError(
              ExtractErrorMessage(LRawBody, LHttpResp.StatusCode),
              LHttpResp.StatusCode, LRawBody);
          end;

          Result := LSSEStream.BuildResponse;
        finally
          LSSEStream.Free;
        end;
      end
      else
      begin
        LHttpResp := LHttp.Post(BuildEndpointURL, LRequestStream, TStream(nil), LHeaders);
        LRawBody := LHttpResp.ContentAsString(TEncoding.UTF8);

        if LHttpResp.StatusCode >= 400 then
          raise ETokensTokenLLMException.CreateError(
            ExtractErrorMessage(LRawBody, LHttpResp.StatusCode),
            LHttpResp.StatusCode, LRawBody);

        Result := ParseSyncResponse(LRawBody);
      end;
    finally
      LRequestStream.Free;
    end;
  finally
    LHttp.Free;
  end;
end;

function TTokensTokenLLMClient.SummarizeConversationTurns(
  const APreviousSummary: string;
  const AOldMessages: TArray<TTokensTokenLLMMessage>): string;
var
  LHttp: THTTPClient;
  LHeaders: TNetHeaders;
  LPromptSB: TStringBuilder;
  LSysMsg, LUserMsg: TTokensTokenLLMMessage;
  LPayloadObj: TJSONObject;
  LRequestBytes: TBytes;
  LRequestStream: TBytesStream;
  LHttpResp: IHTTPResponse;
  LRawBody, LCleaned: string;
  LParsed: TTokensTokenLLMResponse;
  I: Integer;
begin
  if Length(AOldMessages) = 0 then
    Exit(APreviousSummary.Trim);

  if FApiKey.Trim = '' then
    Exit(BuildDeterministicTurnsDigest(APreviousSummary, AOldMessages));

  LPromptSB := TStringBuilder.Create;
  try
    if APreviousSummary.Trim <> '' then
    begin
      LPromptSB.AppendLine('RESUMO ACUMULADO ANTERIOR:');
      LPromptSB.AppendLine(APreviousSummary.Trim);
      LPromptSB.AppendLine;
    end;

    LPromptSB.AppendLine('NOVOS TURNOS ANTIGOS A INCORPORAR NO RESUMO:');
    for I := 0 to High(AOldMessages) do
    begin
      LCleaned := StripRedundantChartPayloads(AOldMessages[I].Content);
      if LCleaned.Length > 900 then
        LCleaned := LCleaned.Substring(0, 900) + '...';
      if AOldMessages[I].Role = lrUser then
        LPromptSB.AppendLine('[Usuário]: ' + LCleaned)
      else if AOldMessages[I].Role = lrAssistant then
        LPromptSB.AppendLine('[Assistente]: ' + LCleaned);
    end;

    LSysMsg := TTokensTokenLLMMessage.SystemMsg(
      'Você é um compactador fiel de contexto para um assistente analítico de ERP. ' +
      'Consolide o resumo anterior (se houver) e os turnos antigos em tópicos curtos e objetivos em português (máximo de 10 linhas). ' +
      'PRESERVE OBRIGATORIAMENTE: (1) escopo e filtros definidos pelo usuário (filial/empresa, período/datas, vendedor, UF, série/status), ' +
      '(2) nomes/códigos exatos de clientes, produtos ou vendedores mencionados, e ' +
      '(3) valores numéricos, totais e conclusões principais já apurados. ' +
      'Responda APENAS com os tópicos consolidados, sem introdução.'
    );
    LUserMsg := TTokensTokenLLMMessage.UserMsg(LPromptSB.ToString);
  finally
    LPromptSB.Free;
  end;

  try
    LPayloadObj := BuildCustomRequestPayload(
      TArray<TTokensTokenLLMMessage>.Create(LSysMsg, LUserMsg),
      False,
      False,
      450
    );
    try
      LRequestBytes := TEncoding.UTF8.GetBytes(LPayloadObj.ToJSON);
    finally
      LPayloadObj.Free;
    end;

    LHttp := THTTPClient.Create;
    try
      LHttp.ConnectionTimeout := 10000;
      LHttp.SendTimeout := 15000;
      LHttp.ResponseTimeout := 25000;

      SetLength(LHeaders, 2);
      LHeaders[0] := TNameValuePair.Create('Authorization', 'Bearer ' + FApiKey.Trim);
      LHeaders[1] := TNameValuePair.Create('Content-Type', 'application/json');

      LRequestStream := TBytesStream.Create(LRequestBytes);
      try
        LHttpResp := LHttp.Post(BuildEndpointURL, LRequestStream, TStream(nil), LHeaders);
        LRawBody := LHttpResp.ContentAsString(TEncoding.UTF8);
        if LHttpResp.StatusCode >= 400 then
          Exit(BuildDeterministicTurnsDigest(APreviousSummary, AOldMessages));

        LParsed := ParseSyncResponse(LRawBody);
        if LParsed.Content.Trim <> '' then
          Result := LParsed.Content.Trim
        else
          Result := BuildDeterministicTurnsDigest(APreviousSummary, AOldMessages);
      finally
        LRequestStream.Free;
      end;
    finally
      LHttp.Free;
    end;
  except
    Result := BuildDeterministicTurnsDigest(APreviousSummary, AOldMessages);
  end;
end;

function TTokensTokenLLMClient.ContinueChat(AStream: Boolean;
  const AOnChunk: TTokensTokenLLMStreamChunkProc): TTokensTokenLLMResponse;
var
  LMessages: TList<TTokensTokenLLMMessage>;
  LSysPrompt, LSummaryBlock: string;
begin
  LMessages := TList<TTokensTokenLLMMessage>.Create;
  try
    LSysPrompt := FSystemPrompt.Trim;
    if FConversationSummary.Trim <> '' then
    begin
      LSummaryBlock :=
        '====================================================================' + sLineBreak +
        'MEMÓRIA CONSOLIDADA DE TURNOS ANTERIORES DESTA CONVERSA:' + sLineBreak +
        '====================================================================' + sLineBreak +
        FConversationSummary.Trim + sLineBreak +
        '(Mantenha consistência com os filtros, entidades e valores apurados acima quando a nova pergunta der continuidade ao assunto.)';
      if LSysPrompt <> '' then
        LSysPrompt := LSysPrompt + sLineBreak + sLineBreak + LSummaryBlock
      else
        LSysPrompt := LSummaryBlock;
    end;

    if LSysPrompt <> '' then
      LMessages.Add(TTokensTokenLLMMessage.SystemMsg(LSysPrompt));
    LMessages.AddRange(FHistory);

    Result := SendChat(LMessages.ToArray, AStream, AOnChunk);
    FHistory.Add(Result.ToAssistantMessage);
  finally
    LMessages.Free;
  end;
end;

function TTokensTokenLLMClient.Chat(const AUserMessage: string; AStream: Boolean;
  const AOnChunk: TTokensTokenLLMStreamChunkProc): TTokensTokenLLMResponse;
begin
  AddUserMessage(AUserMessage);
  Result := ContinueChat(AStream, AOnChunk);
end;

function TTokensTokenLLMClient.Ask(const APrompt, ASystemPrompt: string): string;
var
  LMessages: TList<TTokensTokenLLMMessage>;
  LSys: string;
begin
  LMessages := TList<TTokensTokenLLMMessage>.Create;
  try
    if ASystemPrompt.Trim <> '' then
      LSys := ASystemPrompt
    else
      LSys := FSystemPrompt;

    if LSys.Trim <> '' then
      LMessages.Add(TTokensTokenLLMMessage.SystemMsg(LSys));
    LMessages.Add(TTokensTokenLLMMessage.UserMsg(APrompt));

    Result := SendChat(LMessages.ToArray, False, nil).Content;
  finally
    LMessages.Free;
  end;
end;

function TTokensTokenLLMClient.AskStream(const APrompt: string;
  const AOnChunk: TTokensTokenLLMStreamChunkProc; const ASystemPrompt: string): string;
var
  LMessages: TList<TTokensTokenLLMMessage>;
  LSys: string;
begin
  LMessages := TList<TTokensTokenLLMMessage>.Create;
  try
    if ASystemPrompt.Trim <> '' then
      LSys := ASystemPrompt
    else
      LSys := FSystemPrompt;

    if LSys.Trim <> '' then
      LMessages.Add(TTokensTokenLLMMessage.SystemMsg(LSys));
    LMessages.Add(TTokensTokenLLMMessage.UserMsg(APrompt));

    Result := SendChat(LMessages.ToArray, True, AOnChunk).Content;
  finally
    LMessages.Free;
  end;
end;

end.
